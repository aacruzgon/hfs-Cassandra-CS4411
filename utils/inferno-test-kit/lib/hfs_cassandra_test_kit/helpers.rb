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
  # The extension HFS puts on a CapabilityStatement searchParam, one per
  # modifier it serves, each with a valueCode: SEARCH_MODIFIER_EXTENSION_URL in
  # crates/rest/src/handlers/capabilities.rs ("FHIR R4/R5
  # CapabilityStatement.rest.resource.searchParam has no native `modifier`
  # element").
  MODIFIER_EXTENSION = 'http://heliossoftware.com/fhir/StructureDefinition/capabilitystatement-search-modifier'.freeze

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

    # GET /metadata with Inferno's fhir_get_capability_statement, checked as
    # us-core-test-kit's ConformanceSupportTest checks it, then parsed as JSON
    # so a test sees exactly the elements the server sent. Tests in group 4
    # fetch their own copy, so each can run alone from the UI.
    def capability_statement
      fhir_get_capability_statement
      assert_response_status(200)
      assert_resource_type(:capability_statement)
      statement_json
    end

    # The statement a request returned (the last one by default, or the
    # `uses_request` one), as parsed JSON.
    def statement_json(req = request)
      assert_valid_json(req.response_body)
      JSON.parse(req.response_body)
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

    # The modifiers HFS declares on one searchParam entry.
    def declared_modifiers(param)
      Array(param['extension']).select { |e| e['url'] == MODIFIER_EXTENSION }.map { |e| e['valueCode'] }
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

  # One sentence of the FHIR spec a test relies on: its requirement level as
  # the page states it ('SHALL', 'SHOULD', 'MAY', 'should (lower case)' or
  # 'descriptive' for a sentence with no conformance keyword), the sentence
  # quoted from the page, and the page's URL with its anchor.
  Spec = Struct.new(:level, :quote, :url) do
    def markdown
      "**Spec (#{level}):** \"#{quote}\" ([#{url.delete_prefix('https://hl7.org/fhir/')}](#{url}))"
    end

    def line
      "#{level} #{url}: \"#{quote}\""
    end
  end

  # Builds a test in the style of inferno-framework/us-core-test-kit: the
  # description quotes the spec sentences the test checks, with their level
  # and anchor, then names the rejection-table row of the design document.
  # The row comes from ROWS by the test's id. `design:` is set when the
  # expectation comes from the design and not from the spec, and says how
  # the two relate; `note:` adds context that is neither; `inferno:` names the Inferno
  # feature the test relies on where that is not obvious. The same citation
  # is the test's first message, so it is in the results JSON too.
  module CitedTests
    # `makes:` and `uses:` name a request shared between tests (Inferno's
    # makes_request and uses_request, as us-core-test-kit's capability tests do).
    def cited_test(id, title, specs:, design: nil, note: nil, inferno: nil, makes: nil, uses: nil, &body)
      specs = [specs].flatten # not Array(): a Struct splats into its fields
      row = ROWS.fetch(id)
      parts = specs.map(&:markdown)
      parts << "**Design (rejection table, #{DESIGN}):** #{row}"
      parts << "**Design, not a spec requirement:** #{design}" if design
      parts << "**Note:** #{note}" if note
      parts << "**Inferno:** #{inferno}" if inferno
      message = "Spec: #{specs.map(&:line).join(' | ')}. Design row: #{row}."
      message += " Design, not a spec requirement: #{design}" if design
      test_body = body
      test do
        id id
        title title
        description parts.join("\n\n")
        makes_request makes if makes
        uses_request uses if uses
        include Helpers

        run do
          info message
          instance_exec(&test_body)
        end
      end
    end
  end
end
