module HfsCassandraTestKit
  # Group 4: each request a Cassandra primary does not serve answers its
  # documented status with an OperationOutcome, and the parameter is absent
  # from the CapabilityStatement (roadmap Step 8, "Inferno test kit", group 4).
  # The statuses, issue codes and messages are those of
  # `step6_search_rejections_through_rest` in
  # crates/hfs/tests/cassandra_milestone_a.rs and of
  # docs/Cassandra/schema/coverage.md section 6. Against PostgreSQL most
  # fail by design: it serves these searches.
  class DeclaredRejectionsGroup < Inferno::TestGroup
    extend CitedTests

    id :declared_rejections
    title '4. Declared rejections'
    description <<~DESCRIPTION
      String and reference parameters 400, `:exact` 400, `_sort` and `_offset` 400, a chain 400, `_has` with an
      unserved terminal 400, `_include`, `_revinclude` and `_text` 501, and a transaction Bundle refused; each with
      an OperationOutcome and a check that `/metadata` does not advertise it.
    DESCRIPTION

    SEARCH = "#{R4}/search.html".freeze
    UNSUPPORTED = 'Servers are not required to implement any of the standard search parameters ' \
                  '(except for the _id parameter described above).'.freeze

    # A check on /metadata: the refused parameter or feature is not listed.
    module Absent
      def assert_param_absent(statement, type, name)
        listed = search_params(statement_type(statement, type)).map(&:first)
        assert !listed.include?(name), "/metadata lists #{type}?#{name}, which this search refuses"
      end
    end

    def self.rejection(id, title, path:, status:, issue:, details:, row:, spec:, url:, &absent)
      cited_test(id, title, row:, spec:, url:) do
        extend Absent

        search(path)
        assert_status(status)
        assert_outcome(issue:, details:)
        instance_exec(capability_statement, &absent)
      end
    end

    rejection :dr_01_string, 'String parameter: Patient?name=smith is 400',
              path: 'Patient?name=smith', status: 400, issue: 'invalid',
              details: 'unsupported search parameter type: string',
              row: 'String, reference, number, quantity, composite search ✗ (rejected with 400)',
              spec: UNSUPPORTED, url: "#{SEARCH}#standard" do |cs|
      assert_param_absent(cs, 'Patient', 'name')
    end

    rejection :dr_02_reference, 'Reference parameter: Observation?subject=Patient/1 is 400',
              path: 'Observation?subject=Patient/1', status: 400, issue: 'invalid',
              details: 'unsupported search parameter type: reference',
              row: 'String, reference, number, quantity, composite search ✗ (rejected with 400)',
              spec: UNSUPPORTED, url: "#{SEARCH}#standard" do |cs|
      assert_param_absent(cs, 'Observation', 'subject')
    end

    rejection :dr_03_exact, ':exact on a token: Patient?gender:exact=female is 400',
              path: 'Patient?gender:exact=female', status: 400, issue: 'invalid',
              details: "search modifier ':exact' is not supported",
              row: ':exact modifier: not implementable, 400 on any type',
              spec: 'Server SHALL reject any search request that contains is suffixed by a modifier that the server ' \
                    'does not support for that parameter.',
              url: "#{SEARCH}#modifiers" do |cs|
      gender = Array(statement_type(cs, 'Patient')['searchParam']).find { |p| p['name'] == 'gender' }
      assert gender.nil? || !gender.key?('extension'), '/metadata declares modifiers on Patient gender'
    end

    rejection :dr_04_sort, '_sort other than the native order: Patient?_sort=birthdate is 400',
              path: 'Patient?_sort=birthdate', status: 400, issue: 'invalid', details: '_sort is not supported',
              row: 'Offset pagination; single- and multi-field sorting ✗',
              spec: 'Servers can choose how to sort the return results, though they SHOULD honor the _sort parameter.',
              url: "#{SEARCH}#conformance" do |cs|
      assert_param_absent(cs, 'Patient', '_sort')
    end

    rejection :dr_05_offset, 'Offset paging: Patient?_offset=20 is 400',
              path: 'Patient?_offset=20', status: 400, issue: 'invalid', details: '_offset is not supported',
              row: 'Offset pagination; single- and multi-field sorting ✗',
              spec: 'Servers SHOULD support paging for the results of a search or history interaction, and if they do, ' \
                    'they SHALL conform to this method',
              url: "#{R4}/http.html#paging" do |cs|
      assert_param_absent(cs, 'Patient', '_offset')
    end

    cited_test :dr_06_chain, 'Chain: Observation?subject:Patient.identifier=<a Patient that exists> is 400',
               row: '_text, _content, _filter, chaining, _has, _include, _revinclude ✗ (a chain fails at the hop ' \
                    'that needs a reference parameter, 400)',
               spec: 'Servers can choose when and where to implement parameter chaining',
               url: "#{SEARCH}#conformance" do
      extend Absent

      value = "chain-#{run_suffix}"
      put_resource("Patient/#{value}", { 'resourceType' => 'Patient', 'id' => value,
                                         'identifier' => [{ 'system' => 'urn:hfs-inferno-kit:chain', 'value' => value }] })
      assert_status([200, 201])
      search("Observation?subject:Patient.identifier=urn:hfs-inferno-kit:chain%7C#{value}")
      assert_status(400)
      assert_outcome(issue: 'invalid', details: 'unsupported search parameter type: reference')
      assert_param_absent(capability_statement, 'Observation', 'subject')
    end

    rejection :dr_07_has_unserved, '_has with an unserved terminal: Patient?_has:Observation:patient:value-quantity=gt5 is 400',
              path: 'Patient?_has:Observation:patient:value-quantity=gt5', status: 400, issue: 'invalid',
              details: 'unsupported search parameter type: quantity',
              row: '_has ◐: through the shared resolver, when its terminal parameter is token, date or URI; ' \
                   'one whose terminal we do not serve is 400',
              spec: UNSUPPORTED, url: "#{SEARCH}#standard" do |cs|
      assert_param_absent(cs, 'Observation', 'value-quantity')
    end

    rejection :dr_08_include, '_include: Observation?_include=Observation:patient is 501',
              path: 'Observation?_include=Observation:patient', status: 501, issue: 'not-supported',
              details: '_include not supported',
              row: '_text, _content, _filter, chaining, _has, _include, _revinclude ✗ (_include 501)',
              spec: 'Servers can choose when and where to implement parameter chaining, and when and where they support ' \
                    'the _include parameter.',
              url: "#{SEARCH}#conformance" do |cs|
      assert !statement_type(cs, 'Observation').key?('searchInclude'), '/metadata lists Observation searchInclude'
    end

    rejection :dr_09_revinclude, '_revinclude: Patient?_revinclude=Provenance:target is 501',
              path: 'Patient?_revinclude=Provenance:target', status: 501, issue: 'not-supported',
              details: '_revinclude not supported',
              row: '_text, _content, _filter, chaining, _has, _include, _revinclude ✗ (_revinclude 501)',
              spec: 'Servers can choose when and where to implement parameter chaining, and when and where they support ' \
                    'the _include parameter.',
              url: "#{SEARCH}#conformance" do |cs|
      assert !statement_type(cs, 'Patient').key?('searchRevInclude'), '/metadata lists Patient searchRevInclude'
    end

    rejection :dr_10_text, '_text: Patient?_text=fever is 501',
              path: 'Patient?_text=fever', status: 501, issue: 'not-supported', details: 'full-text search not available',
              row: '_text, _content, _filter, ... ✗ (_text and _content are 501 by name)',
              spec: UNSUPPORTED, url: "#{SEARCH}#standard" do |cs|
      assert_param_absent(cs, 'Patient', '_text')
    end

    rejection :dr_11_content, '_content: Patient?_content=fever is 501',
              path: 'Patient?_content=fever', status: 501, issue: 'not-supported', details: 'full-text search not available',
              row: '_text, _content, _filter, ... ✗ (_text and _content are 501 by name)',
              spec: UNSUPPORTED, url: "#{SEARCH}#standard" do |cs|
      assert_param_absent(cs, 'Patient', '_content')
    end

    cited_test :dr_12_transaction, 'Transaction Bundle: refused with 501 not-supported before any entry is applied',
               row: 'Transaction bundles, conditional operations, conditional patch ✗ (coverage.md section 6: 501, ' \
                    'AtomicityUnsupported, before any entry is applied)',
               spec: 'Servers that don\'t support the batches or transactions SHOULD return an HTTP 400 error and MAY ' \
                     'include an OperationOutcome.',
               url: "#{R4}/http.html#transaction" do
      info 'HFS answers 501, not the 400 this SHOULD names: a documented departure (coverage.md section 6; ' \
           'docs/Cassandra/demo/demo.py, "transaction bundle").'
      id = "in-transaction-#{run_suffix}"
      bundle = { 'resourceType' => 'Bundle', 'type' => 'transaction',
                 'entry' => [{ 'resource' => { 'resourceType' => 'Patient', 'id' => id },
                               'request' => { 'method' => 'PUT', 'url' => "Patient/#{id}" } }] }
      post('', body: JSON.generate(bundle), headers: fhir_json_headers)
      assert_status(501)
      assert_outcome(issue: 'not-supported')
      get("Patient/#{id}")
      assert_status(404)
      system = Array(capability_statement.dig('rest', 0, 'interaction')).map { |i| i['code'] }
      assert !system.include?('transaction'), '/metadata lists the transaction interaction'
    end
  end
end
