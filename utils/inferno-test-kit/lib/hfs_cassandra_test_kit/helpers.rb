require 'json'
require 'securerandom'
require 'faraday'

# Faraday's default NestedParamsEncoder keeps only the last of a repeated
# query key, so `birthdate=ge1960&birthdate=lt2000` would go out as
# `birthdate=lt2000`. FHIR ANDs a repeated parameter (R4 search.html#combining),
# so the kit sends every occurrence.
Faraday::Utils.default_params_encoder = Faraday::FlatParamsEncoder

module HfsCassandraTestKit
  # Where every test's citations point. Each test names one row of the
  # rejection table, the "Scope: the Cassandra column of the capability
  # matrix" table of docs/Cassandra/cassandra-discussion.md, and the R4
  # sentence it enforces, quoted from the page it links.
  DESIGN = 'docs/Cassandra/cassandra-discussion.md, "Scope: the Cassandra column of the capability matrix"'.freeze
  R4 = 'https://hl7.org/fhir/R4'.freeze

  # Methods every test of the kit uses. They read the last request Inferno
  # stored, so a failure message shows what the server answered.
  module Helpers
    def json_body(req = request)
      JSON.parse(req.response_body.to_s)
    rescue JSON::ParserError
      nil
    end

    def header(name, req = request)
      req.response_header(name)&.value
    end

    def assert_status(expected, req = request)
      assert Array(expected).include?(req.status),
             "#{req.verb.upcase} #{req.url}: expected HTTP #{Array(expected).join(' or ')}, got #{req.status}: " \
             "#{req.response_body.to_s[0, 400]}"
    end

    # The body is an OperationOutcome; with `issue`, one of its issues has
    # that code; with `details`, one issue's details.text or diagnostics
    # contains it, so the refusal is the one the test names.
    def assert_outcome(issue: nil, details: nil, req: request)
      body = json_body(req)
      assert body.is_a?(Hash) && body['resourceType'] == 'OperationOutcome',
             "#{req.url}: expected an OperationOutcome body, got #{req.response_body.to_s[0, 300]}"
      issues = Array(body['issue'])
      if issue
        assert issues.any? { |i| i['code'] == issue },
               "#{req.url}: expected an issue with code '#{issue}', got #{issues.map { |i| i['code'] }.inspect}"
      end
      return unless details

      texts = issues.flat_map { |i| [i.dig('details', 'text'), i['diagnostics']] }.compact
      assert texts.any? { |t| t.include?(details) },
             "#{req.url}: expected an issue whose text contains '#{details}', got #{texts.inspect}"
    end

    def assert_searchset(req = request)
      body = json_body(req)
      assert body.is_a?(Hash) && body['resourceType'] == 'Bundle' && body['type'] == 'searchset',
             "#{req.url}: expected a searchset Bundle, got #{req.response_body.to_s[0, 300]}"
      body
    end

    def entry_ids(bundle)
      Array(bundle['entry'])
        .select { |e| e.dig('search', 'mode').nil? || e.dig('search', 'mode') == 'match' }
        .map { |e| e.dig('resource', 'id') }
    end

    # GET /metadata, parsed. Tests that need the statement fetch their own
    # copy, so each can run alone from the UI.
    def capability_statement
      get('metadata', name: nil)
      assert_status(200)
      body = json_body
      assert body.is_a?(Hash) && body['resourceType'] == 'CapabilityStatement',
             "GET /metadata: expected a CapabilityStatement, got #{request.response_body.to_s[0, 200]}"
      body
    end

    def statement_types(statement)
      Array(statement.dig('rest', 0, 'resource'))
    end

    def statement_type(statement, type)
      statement_types(statement).find { |t| t['type'] == type } ||
        (raise Inferno::Exceptions::AssertionException, "/metadata lists no #{type}")
    end

    def interaction_codes(entry)
      Array(entry['interaction']).map { |i| i['code'] }
    end

    def search_params(entry)
      Array(entry['searchParam']).map { |p| [p['name'], p['type']] }
    end

    def r5_or_later?(statement)
      !statement['fhirVersion'].to_s.start_with?('4.')
    end

    # A fresh suffix, so each run's resources are its own on a shared server.
    def run_suffix
      @run_suffix ||= SecureRandom.hex(5)
    end

    def fhir_json_headers(extra = {})
      { 'Content-Type' => 'application/fhir+json', 'Accept' => 'application/fhir+json' }.merge(extra)
    end

    def put_resource(path, resource, headers: {})
      put(path, body: JSON.generate(resource), headers: fhir_json_headers(headers))
    end

    def post_resource(path, resource, headers: {})
      post(path, body: JSON.generate(resource), headers: fhir_json_headers(headers))
    end

    def search(path, headers: {})
      get(path, headers: { 'Accept' => 'application/fhir+json' }.merge(headers))
    end
  end

  # Builds a test from one row: its id, title, the design row and the R4
  # sentence it enforces. The citation is the test's description and its
  # first message, so it is also in the results JSON.
  module CitedTests
    def cited_test(id, title, row:, spec:, url:, &body)
      citation = "Rejection-table row: #{row} (#{DESIGN}). Spec: \"#{spec}\" (#{url})."
      test do
        id id
        title title
        description citation
        include Helpers

        run do
          info citation
          instance_exec(&body)
        end
      end
    end
  end
end
