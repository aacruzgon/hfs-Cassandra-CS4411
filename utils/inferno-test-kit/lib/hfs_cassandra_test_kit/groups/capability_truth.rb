module HfsCassandraTestKit
  # Group 1: /metadata advertises exactly what a Cassandra primary serves
  # (roadmap Step 8, "Inferno test kit", group 1). The rows mirror
  # `metadata_through_rest` and `search_statement_rows` in
  # crates/hfs/tests/cassandra_milestone_a.rs, the current truth on Cassandra.
  # Against PostgreSQL several fail by design: it serves string and reference
  # search, includes, transactions and history.
  #
  # The spec requires a statement that "describes the functionality of the
  # server end-point" (R4 http.html#capabilities, SHALL) and defines each
  # element descriptively; it has no sentence that forbids listing a
  # parameter or interaction the server refuses. That the statement lists
  # only what Cassandra serves is the design's reading ("Capabilities and
  # rejection": without it "a Cassandra deployment would therefore
  # over-advertise"), and each test that relies on it says so.
  class CapabilityTruthGroup < Inferno::TestGroup
    extend CitedTests

    id :capability_truth
    title '1. Capability truth'
    # Its tests read the statement ct_01 fetches (uses_request), so they run
    # together: "run_as_group makes a group run as a single unit. When true,
    # users will not be able to run any of the group's children individually"
    # (Inferno docs, writing-tests/properties.html, "Run as Group").
    run_as_group
    description <<~DESCRIPTION
      `GET /metadata` lists only token, date and URI search parameters, plus `_list` (and `_in` from R5),
      which REST resolves into `_id`; no string parameters, no reference parameters other than `_in`,
      no `_include` or `_revinclude`, no `transaction` interaction and no history interactions, while
      `vread`, `readHistory` and `versioning: versioned` stay. The first test fetches the statement and
      the others read that same response (Inferno's `makes_request` / `uses_request`), so the group
      runs as one unit (`run_as_group`).
    DESCRIPTION

    DEFS = "#{R4}/capabilitystatement-definitions.html".freeze
    CAPABILITIES = Spec.new('SHALL', 'Applications SHALL return a resource that describes the functionality of the server ' \
                                     'end-point.', "#{R4}/http.html#capabilities").freeze
    INTERACTION = Spec.new('descriptive', 'Identifies a restful operation supported by the solution.',
                           "#{DEFS}#CapabilityStatement.rest.resource.interaction").freeze
    SEARCH_PARAM = Spec.new('descriptive', 'Search parameters for implementations to support and/or make use of - either ' \
                                           'references to ones defined in the specification, or additional ones defined ' \
                                           'for/by the implementation.',
                            "#{DEFS}#CapabilityStatement.rest.resource.searchParam").freeze
    # Where the design says the statement must not over-advertise: the bullet
    # on SearchCapabilityProvider under "Consistency, failure handling and
    # rejection" in docs/Cassandra/cassandra-discussion.md.
    SECTION = 'cassandra-discussion.md, "Consistency, failure handling and rejection"'.freeze
    LISTS_ONLY_SERVED = 'that the statement lists only what the server serves is the design\'s reading of "describes the ' \
                        "functionality\" (#{SECTION}: otherwise \"a Cassandra deployment would therefore over-advertise\"); " \
                        'the spec has no sentence that forbids listing something the server refuses.'.freeze

    cited_test :ct_01_metadata, 'GET /metadata answers a CapabilityStatement',
               specs: CAPABILITIES,
               inferno: '`fhir_get_capability_statement` with `makes_request :capability_statement`, as ' \
                        'us-core-test-kit\'s ConformanceSupportTest does.',
               makes: :capability_statement do
      fhir_get_capability_statement(name: :capability_statement)
      assert_response_status(200)
      assert_resource_type(:capability_statement)
      statement = statement_json
      assert statement.dig('rest', 0, 'mode') == 'server', "rest[0].mode is #{statement.dig('rest', 0, 'mode').inspect}"
    end

    cited_test :ct_02_search_type_everywhere, 'Every resource type lists search-type',
               specs: [CAPABILITIES, INTERACTION],
               design: 'the expectation is the design\'s: Cassandra serves search on every type, so the statement ' \
                       "lists search-type on every type (#{SECTION}: \"Since that commit `/metadata` lists `search-type` " \
                       'on every type").',
               uses: :capability_statement do
      statement = statement_json
      without = statement_types(statement).reject { |t| interaction_codes(t).include?('search-type') }.map { |t| t['type'] }
      assert without.empty?, "types without search-type: #{without.inspect}"
    end

    cited_test :ct_03_only_token_date_uri, 'Every listed search parameter is token, date or uri, besides _list and _in',
               specs: [CAPABILITIES, SEARCH_PARAM],
               design: "#{LISTS_ONLY_SERVED} `_list` and, from R5, `_in` (a reference parameter there) are listed " \
                       'because REST resolves them into `_id` before the backend is called.',
               uses: :capability_statement do
      statement = statement_json
      from_r5 = r5_or_later?(statement)
      unserved = statement_types(statement).flat_map { |t| search_params(t) }
        .reject { |name, type| %w[token date uri].include?(type) || name == '_list' || (from_r5 && name == '_in') }
        .map { |name, type| "#{name}:#{type}" }.uniq.sort
      assert unserved.empty?, "listed parameters Cassandra does not serve: #{unserved.first(40).inspect}" \
                              "#{" (and #{unserved.size - 40} more)" if unserved.size > 40}"
    end

    cited_test :ct_04_no_text_or_content, 'No _text or _content parameter is listed',
               specs: [CAPABILITIES, SEARCH_PARAM],
               design: LISTS_ONLY_SERVED, uses: :capability_statement do
      statement = statement_json
      listed = statement_types(statement).flat_map { |t| search_params(t) }
        .map(&:first).select { |n| %w[_text _content].include?(n) }.uniq
      assert listed.empty?, "listed: #{listed.inspect}"
    end

    cited_test :ct_05_list_everywhere, 'Every resource type lists _list',
               specs: [Spec.new('descriptive', 'The _list parameter allows for the retrieval of resources that are ' \
                                               'referenced by a List resource.', "#{R4}/search.html#list"),
                       SEARCH_PARAM],
               design: 'the spec does not require `_list`; the design serves it on every type because REST resolves ' \
                       'it into an `_id` filter (`list_resolver.rs`).',
               uses: :capability_statement do
      statement = statement_json
      without = statement_types(statement).reject { |t| search_params(t).any? { |n, _| n == '_list' } }.map { |t| t['type'] }
      assert without.empty?, "types without _list: #{without.inspect}"
    end

    cited_test :ct_06_in_from_r5, '_in is listed exactly from R5',
               specs: Spec.new('descriptive', 'The standard search parameter _in is used to match resources against ' \
                                              'active membership in collection resources.',
                               'https://hl7.org/fhir/R5/search.html#_in'),
               design: 'R4 defines no `_in` (R4 search.html does not name it); the design lists it from R5 because ' \
                       'REST resolves it into `_id` (`in_resolver.rs`).',
               uses: :capability_statement do
      statement = statement_json
      from_r5 = r5_or_later?(statement)
      wrong = statement_types(statement).reject { |t| search_params(t).any? { |n, _| n == '_in' } == from_r5 }.map { |t| t['type'] }
      assert wrong.empty?, "fhirVersion #{statement['fhirVersion']}: types whose _in listing is wrong: #{wrong.first(20).inspect}"
    end

    cited_test :ct_07_no_includes, 'No resource type lists searchInclude or searchRevInclude',
               specs: [CAPABILITIES, Spec.new('descriptive', 'A list of _include values supported by the server.',
                                              "#{DEFS}#CapabilityStatement.rest.resource.searchInclude")],
               design: LISTS_ONLY_SERVED, uses: :capability_statement do
      statement = statement_json
      with = statement_types(statement).select { |t| t.key?('searchInclude') || t.key?('searchRevInclude') }.map { |t| t['type'] }
      assert with.empty?, "types with includes: #{with.first(20).inspect}"
    end

    cited_test :ct_08_no_modifier_extension, 'No search parameter declares a modifier (HFS\'s modifier extension)',
               specs: [CAPABILITIES,
                       Spec.new('SHALL', 'Server SHALL reject any search request that contains is suffixed by a modifier ' \
                                         'that the server does not support for that parameter.',
                                "#{R4}/search.html#modifiers")],
               design: 'the R4 CapabilityStatement has no element for modifiers; HFS declares them in an extension on ' \
                       "`searchParam` (`#{MODIFIER_EXTENSION}`, one per `valueCode`; " \
                       '`SEARCH_MODIFIER_EXTENSION_URL` in `crates/rest/src/handlers/capabilities.rs`), and Cassandra ' \
                       'serves no modifier, so the design expects none declared.',
               uses: :capability_statement do
      statement = statement_json
      with = statement_types(statement).flat_map { |t| Array(t['searchParam']) }
        .select { |p| declared_modifiers(p).any? }.map { |p| p['name'] }.uniq
      assert with.empty?, "parameters with #{MODIFIER_EXTENSION}: #{with.first(20).inspect}"
    end

    cited_test :ct_09_batch_not_transaction, 'The system interactions list batch and not transaction',
               specs: [CAPABILITIES, Spec.new('descriptive', 'A coded identifier of the operation, supported by the system.',
                                              "#{DEFS}#CapabilityStatement.rest.interaction.code")],
               design: LISTS_ONLY_SERVED, uses: :capability_statement do
      statement = statement_json
      system = Array(statement.dig('rest', 0, 'interaction')).map { |i| i['code'] }
      assert system.include?('batch'), "system interactions #{system.inspect} lack batch"
      assert !system.include?('transaction'), "system interactions #{system.inspect} list transaction"
    end

    cited_test :ct_10_no_history, 'No history interaction is listed, on any type or the system',
               specs: [CAPABILITIES, INTERACTION],
               design: "#{LISTS_ONLY_SERVED} ADR-aacruzgon-0025: \"no history\" means the history interactions, " \
                       'not `readHistory`.',
               uses: :capability_statement do
      statement = statement_json
      with = statement_types(statement)
        .select { |t| interaction_codes(t).intersect?(%w[history-instance history-type]) }.map { |t| t['type'] }
      assert with.empty?, "types with a history interaction: #{with.first(20).inspect}"
      system = Array(statement.dig('rest', 0, 'interaction')).map { |i| i['code'] }
      assert !system.include?('history-system'), 'history-system is listed'
    end

    cited_test :ct_11_vread_versioned, 'Every type lists vread, readHistory true and versioning versioned',
               specs: [CAPABILITIES,
                       Spec.new('SHOULD', 'Servers that support this API SHOULD provide full version support - that is, ' \
                                          'populate and track versionId correctly, support vread, and implement version ' \
                                          'aware updates.', "#{R4}/http.html#versions"),
                       Spec.new('descriptive', 'A flag for whether the server is able to return past versions as part of ' \
                                               'the vRead operation.',
                                "#{DEFS}#CapabilityStatement.rest.resource.readHistory")],
               design: 'the spec recommends full version support (SHOULD, above) and leaves it the server\'s choice; that ' \
                       'every type declares it, with `vread`, `readHistory: true` and `versioning: versioned`, is the ' \
                       'design\'s ' \
                       '"Versioning (vread) | ○ | In scope", and ADR-aacruzgon-0025 keeps `readHistory` true without ' \
                       'history interactions.',
               uses: :capability_statement do
      statement = statement_json
      ok = lambda do |t|
        interaction_codes(t).include?('vread') && t['readHistory'] == true && t['versioning'] == 'versioned'
      end
      wrong = statement_types(statement).reject(&ok).map { |t| t['type'] }
      assert wrong.empty?, "types without vread, readHistory true or versioning versioned: #{wrong.first(20).inspect}"
    end

    cited_test :ct_12_patient_crud, 'Patient lists read, vread, create, update, patch and delete, and updateCreate',
               specs: [CAPABILITIES, INTERACTION,
                       Spec.new('descriptive', 'A flag to indicate that the server allows or needs to allow the client to ' \
                                               'create new identities on the server (that is, the client PUTs to a location ' \
                                               'where there is no existing resource).',
                                "#{DEFS}#CapabilityStatement.rest.resource.updateCreate")],
               design: 'the spec requires no interaction of a server beyond the statement itself; that Patient lists ' \
                       'all six and `updateCreate: true` is the design\'s "CRUD | ○ | In scope" (the definitions above ' \
                       'only describe the elements).',
               uses: :capability_statement do
      patient = statement_type(statement_json, 'Patient')
      missing = %w[read vread create update patch delete] - interaction_codes(patient)
      assert missing.empty?, "Patient lacks #{missing.inspect}"
      assert patient['updateCreate'] == true, "Patient.updateCreate is #{patient['updateCreate'].inspect}"
    end

    cited_test :ct_13_no_conditional, 'Patient declares no conditional create, update or delete',
               specs: [CAPABILITIES,
                       Spec.new('descriptive', 'A flag that indicates that the server supports conditional create.',
                                "#{DEFS}#CapabilityStatement.rest.resource.conditionalCreate"),
                       Spec.new('descriptive', 'A flag that indicates that the server supports conditional update.',
                                "#{DEFS}#CapabilityStatement.rest.resource.conditionalUpdate"),
                       Spec.new('descriptive', 'A code that indicates how the server supports conditional delete.',
                                "#{DEFS}#CapabilityStatement.rest.resource.conditionalDelete")],
               design: "#{LISTS_ONLY_SERVED} The definitions above only describe the flags; that Patient states " \
                       '`false`/`not-supported` explicitly, rather than leaving the elements out, is what HFS writes ' \
                       '(`metadata_through_rest`) for the design\'s "Transaction bundles, conditional operations, ' \
                       'conditional patch | ✗ | Not implemented".',
               uses: :capability_statement do
      patient = statement_type(statement_json, 'Patient')
      assert patient['conditionalCreate'] == false, "conditionalCreate is #{patient['conditionalCreate'].inspect}"
      assert patient['conditionalUpdate'] == false, "conditionalUpdate is #{patient['conditionalUpdate'].inspect}"
      assert patient['conditionalDelete'] == 'not-supported', "conditionalDelete is #{patient['conditionalDelete'].inspect}"
    end

    cited_test :ct_14_patient_control, 'Control: Patient lists _id, _lastUpdated, _profile, birthdate, identifier, typed',
               specs: Spec.new('SHALL', 'It SHALL be the same as the type in the search parameter definition.',
                               "#{DEFS}#CapabilityStatement.rest.resource.searchParam.type"),
               note: 'the kit is R4-only, and on R4 it expects `_profile` as uri, as `search_statement_rows` in ' \
                     '`crates/hfs/tests/cassandra_milestone_a.rs` does. On R5 ' \
                     '"The _profile search parameter is defined as a reference type parameter." ' \
                     '(https://hl7.org/fhir/R5/search.html#_profile), while HFS still lists it as uri ' \
                     '(HeliosSoftware/hfs#3437), so this control would pass a listing the SHALL above forbids.',
               uses: :capability_statement do
      patient = statement_type(statement_json, 'Patient')
      wanted = %w[_id _lastUpdated _profile birthdate identifier]
      got = search_params(patient).filter_map { |n, t| "#{n}:#{t}" if wanted.include?(n) }.sort
      expected = %w[_id:token _lastUpdated:date _profile:uri birthdate:date identifier:token]
      assert got == expected, "Patient lists #{got.inspect}, expected #{expected.inspect}"
    end
  end
end
