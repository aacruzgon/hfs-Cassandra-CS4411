module HfsCassandraTestKit
  # Group 4: each request a Cassandra primary does not serve answers its
  # documented status with an OperationOutcome, and the parameter is absent
  # from the CapabilityStatement (roadmap Step 8, "Inferno test kit", group 4).
  # The statuses, issue codes and messages are those of
  # `step6_search_rejections_through_rest` in
  # crates/hfs/tests/cassandra_milestone_a.rs and of
  # docs/Cassandra/schema/coverage.md section 6. Against PostgreSQL most
  # fail by design: it serves these searches.
  #
  # Every refusal here is the design's, not the spec's: the spec lets a server
  # leave these out, and for unsupported parameters it says servers SHOULD
  # ignore them by default. What the spec does require of a refusal is
  # checked: a failed search answers 4xx or 5xx with an OperationOutcome
  # (R4 http.html#search, SHALL). Searches use the generic `get`, so the URL
  # is exactly the one each test names (modifiers, `_has:`, chains).
  class DeclaredRejectionsGroup < Inferno::TestGroup
    extend CitedTests

    id :declared_rejections
    title '4. Declared rejections'
    description <<~DESCRIPTION
      String and reference parameters 400, `:exact` 400, `_sort` and `_offset` 400, a chain 400, `_has` with an
      unserved terminal 400, `_include`, `_revinclude`, `_text` and `_content` 501, and a transaction Bundle refused;
      each with an OperationOutcome and a check that `/metadata` does not advertise it. These refusals are the
      design's (the rejection table); each test cites what the spec says about them.
    DESCRIPTION

    SEARCH = "#{R4}/search.html".freeze
    # The R4 page repeats "return value"; the quote keeps the page's words.
    SEARCH_FAILS = Spec.new('SHALL', 'If the search fails (cannot be executed, not that there are no matches), the return ' \
                                     'value return value SHALL be a status code 4xx or 5xx with an OperationOutcome.',
                            "#{R4}/http.html#search").freeze
    IGNORE = Spec.new('SHOULD', 'In general, servers SHOULD ignore unknown or unsupported parameters for the following ' \
                                'reasons:', "#{SEARCH}#errors").freeze
    HONOR_PREFER = Spec.new('SHOULD', "Servers SHOULD honor the client's request, but are not required to do so.",
                            "#{SEARCH}#errors").freeze
    NOT_REQUIRED = Spec.new('descriptive', 'Servers are not required to implement any of the standard search parameters ' \
                                           '(except for the _id parameter described above).', "#{SEARCH}#parameters").freeze
    CAN_CHOOSE = Spec.new('descriptive', 'Servers can choose when and where to implement parameter chaining, and when and ' \
                                         'where they support the _include parameter.', "#{SEARCH}#conformance").freeze
    STRICTER = 'the 400 is the design\'s stricter choice (ADR-aacruzgon-0106): the spec does not require this parameter, ' \
               'and by default it says servers SHOULD ignore an unsupported parameter, so this refusal departs from that ' \
               'SHOULD; the design keeps it because ignoring the parameter would widen the result.'.freeze
    NOT_IMPLEMENTED = 'the 501 is the design\'s answer (`coverage.md` section 6); the spec lets a server leave this out ' \
                      'and, once a search fails, requires only a 4xx or 5xx with an OperationOutcome.'.freeze

    # A check on /metadata: the refused parameter or feature is not listed.
    module Absent
      def assert_param_absent(statement, type, name)
        listed = search_params(statement_type(statement, type)).map(&:first)
        assert !listed.include?(name), "/metadata lists #{type}?#{name}, which this search refuses"
      end
    end

    def self.rejection(id, title, path:, status:, issue:, details:, **cite, &absent)
      cited_test(id, title, **cite) do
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
              specs: [SEARCH_FAILS, IGNORE, NOT_REQUIRED],
              design: STRICTER do |cs|
      assert_param_absent(cs, 'Patient', 'name')
    end

    rejection :dr_02_reference, 'Reference parameter: Observation?subject=Patient/1 is 400',
              path: 'Observation?subject=Patient/1', status: 400, issue: 'invalid',
              details: 'unsupported search parameter type: reference',
              specs: [SEARCH_FAILS, IGNORE, NOT_REQUIRED],
              design: STRICTER do |cs|
      assert_param_absent(cs, 'Observation', 'subject')
    end

    rejection :dr_03_exact, ':exact on a token: Patient?gender:exact=female is 400',
              path: 'Patient?gender:exact=female', status: 400, issue: 'invalid',
              details: "search modifier ':exact' is not supported",
              specs: [Spec.new('SHALL', 'Server SHALL reject any search request that contains is suffixed by a modifier ' \
                                        'that the server does not support for that parameter.', "#{SEARCH}#modifiers"),
                      Spec.new('should (lower case)', 'it should reject a search with the parameter name:exact=Bill, using ' \
                                                      'an HTTP 400 error with an OperationOutcome with a clear error message',
                               "#{SEARCH}#modifiers"),
                      SEARCH_FAILS],
              note: 'the spec grounds this one: it requires the refusal (SHALL) and its example gives 400 with an ' \
                    'OperationOutcome. That `gender` has no `:exact` is the spec\'s too (`:exact` is defined for string ' \
                    'parameters, search.html#modifiers); the design adds only that Cassandra serves `:exact` nowhere.' do |cs|
      gender = Array(statement_type(cs, 'Patient')['searchParam']).find { |p| p['name'] == 'gender' }
      assert gender.nil? || !gender.key?('extension'), '/metadata declares modifiers on Patient gender'
    end

    rejection :dr_04_sort, '_sort other than the native order: Patient?_sort=birthdate is 400',
              path: 'Patient?_sort=birthdate', status: 400, issue: 'invalid', details: '_sort is not supported',
              specs: [SEARCH_FAILS,
                      Spec.new('SHOULD', 'Servers can choose how to sort the return results, though they SHOULD honor the ' \
                                         '_sort parameter.', "#{SEARCH}#conformance")],
              design: 'the 400 departs from the spec\'s SHOULD honor `_sort`; the design accepts `_sort` only when it is ' \
                      'the search\'s native order (C9, ADR-aacruzgon-0027), since Cassandra has one order per table.' do |cs|
      assert_param_absent(cs, 'Patient', '_sort')
    end

    rejection :dr_05_offset, 'Offset paging: Patient?_offset=20 is 400',
              path: 'Patient?_offset=20', status: 400, issue: 'invalid', details: '_offset is not supported',
              specs: [SEARCH_FAILS,
                      SupportedSearchGroup::PAGING],
              design: 'the spec is silent: R4 defines no `_offset` parameter (search.html and http.html do not name it), ' \
                      'and its paging method is page links. The refusal is the design\'s; `_offset` is an HFS parameter ' \
                      'the other backends serve.' do |cs|
      assert_param_absent(cs, 'Patient', '_offset')
    end

    cited_test :dr_06_chain, 'Chain: Observation?subject:Patient.identifier=<a Patient that exists> is 400',
               specs: [SEARCH_FAILS, CAN_CHOOSE],
               design: 'the spec lets a server leave chaining out; the 400 is how the design\'s refusal surfaces: REST\'s ' \
                       'chain resolver runs a reference search on the hop back, and Cassandra refuses reference search ' \
                       '(`coverage.md` section 6, "Chain").',
               inferno: '`fhir_update` seeds the Patient; the chain itself goes out through the generic `get`.' do
      extend Absent

      value = "chain-#{run_suffix}"
      fhir_update(FHIR::Patient.new(id: value, identifier: [{ system: 'urn:hfs-inferno-kit:chain', value: }]), value)
      assert_response_status([200, 201])
      search("Observation?subject:Patient.identifier=urn:hfs-inferno-kit:chain%7C#{value}")
      assert_status(400)
      assert_outcome(issue: 'invalid', details: 'unsupported search parameter type: reference')
      assert_param_absent(capability_statement, 'Observation', 'subject')
    end

    rejection :dr_07_has_unserved, '_has with an unserved terminal: Patient?_has:Observation:patient:value-quantity=gt5 is 400',
              path: 'Patient?_has:Observation:patient:value-quantity=gt5', status: 400, issue: 'invalid',
              details: 'unsupported search parameter type: quantity',
              specs: [SEARCH_FAILS, IGNORE, NOT_REQUIRED],
              design: "#{STRICTER} Here the unsupported parameter is the `_has` terminal, a quantity (C7)." do |cs|
      assert_param_absent(cs, 'Observation', 'value-quantity')
    end

    rejection :dr_08_include, '_include: Observation?_include=Observation:patient is 501',
              path: 'Observation?_include=Observation:patient', status: 501, issue: 'not-supported',
              details: '_include not supported', specs: [SEARCH_FAILS, CAN_CHOOSE],
              design: NOT_IMPLEMENTED do |cs|
      assert !statement_type(cs, 'Observation').key?('searchInclude'), '/metadata lists Observation searchInclude'
    end

    rejection :dr_09_revinclude, '_revinclude: Patient?_revinclude=Provenance:target is 501',
              path: 'Patient?_revinclude=Provenance:target', status: 501, issue: 'not-supported',
              details: '_revinclude not supported', specs: [SEARCH_FAILS, CAN_CHOOSE],
              design: "#{NOT_IMPLEMENTED} The spec's sentence names `_include`; `_revinclude` is its reverse " \
                      '(search.html#revinclude).' do |cs|
      assert !statement_type(cs, 'Patient').key?('searchRevInclude'), '/metadata lists Patient searchRevInclude'
    end

    rejection :dr_10_text, '_text: Patient?_text=fever is 501',
              path: 'Patient?_text=fever', status: 501, issue: 'not-supported', details: 'full-text search not available',
              specs: [SEARCH_FAILS, NOT_REQUIRED],
              design: NOT_IMPLEMENTED do |cs|
      assert_param_absent(cs, 'Patient', '_text')
    end

    rejection :dr_11_content, '_content: Patient?_content=fever is 501',
              path: 'Patient?_content=fever', status: 501, issue: 'not-supported', details: 'full-text search not available',
              specs: [SEARCH_FAILS, NOT_REQUIRED],
              design: NOT_IMPLEMENTED do |cs|
      assert_param_absent(cs, 'Patient', '_content')
    end

    cited_test :dr_12_transaction, 'Transaction Bundle: refused with 501 not-supported before any entry is applied',
               specs: [Spec.new('SHOULD (400), MAY (OperationOutcome)', 'Servers that don\'t support the batches or ' \
                                                                        'transactions SHOULD return an HTTP 400 error and ' \
                                                                        'MAY include an OperationOutcome.',
                                "#{R4}/http.html#transaction"),
                       Spec.new('SHALL', 'For a transaction, servers SHALL either accept all actions and return a 200 OK, ' \
                                         'along with a response bundle (see below), or reject all resources and return an ' \
                                         'HTTP 400 or 500 type response.', "#{R4}/http.html#trules")],
               design: 'the 501 departs from the spec\'s SHOULD return 400; it is REST\'s answer for a backend without ' \
                       'atomic transactions (`coverage.md` section 6; `docs/Cassandra/demo/demo.py`). It does meet the ' \
                       'SHALL: all entries are rejected (the test reads the entry back: 404) with a 500-type response.',
               inferno: '`fhir_transaction`, which the Inferno docs give for batch and transaction Bundles.' do
      id = "in-transaction-#{run_suffix}"
      bundle = FHIR::Bundle.new(type: 'transaction',
                                entry: [{ resource: FHIR::Patient.new(id:), request: { method: 'PUT', url: "Patient/#{id}" } }])
      fhir_transaction(bundle)
      assert_response_status(501)
      assert_outcome(issue: 'not-supported')
      fhir_read(:patient, id)
      assert_response_status(404)
      system = Array(capability_statement.dig('rest', 0, 'interaction')).map { |i| i['code'] }
      assert !system.include?('transaction'), '/metadata lists the transaction interaction'
    end
  end
end
