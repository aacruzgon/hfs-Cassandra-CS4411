module HfsCassandraTestKit
  # Group 1: /metadata advertises exactly what a Cassandra primary serves
  # (roadmap Step 8, "Inferno test kit", group 1). The rows mirror
  # `metadata_through_rest` and `search_statement_rows` in
  # crates/hfs/tests/cassandra_milestone_a.rs, the current truth on Cassandra.
  # Against PostgreSQL several fail by design: it serves string and reference
  # search, includes, transactions and history.
  class CapabilityTruthGroup < Inferno::TestGroup
    extend CitedTests

    id :capability_truth
    title '1. Capability truth'
    description <<~DESCRIPTION
      `GET /metadata` lists only token, date and URI search parameters, plus `_list` (and `_in` from R5),
      which REST resolves into `_id`; no string parameters, no reference parameters other than `_in`,
      no `_include` or `_revinclude`, no `transaction` interaction and no history interactions, while
      `vread`, `readHistory` and `versioning: versioned` stay.
    DESCRIPTION

    DEFS = "#{R4}/capabilitystatement-definitions.html".freeze

    cited_test :ct_01_metadata, 'GET /metadata answers a CapabilityStatement',
               row: 'all rows: the statement is read to check each of them',
               spec: 'Applications SHALL return a resource that describes the functionality of the server end-point.',
               url: "#{R4}/http.html#capabilities" do
      statement = capability_statement
      assert statement.dig('rest', 0, 'mode') == 'server', "rest[0].mode is #{statement.dig('rest', 0, 'mode').inspect}"
    end

    cited_test :ct_02_search_type_everywhere, 'Every resource type lists search-type',
               row: 'Token search ○, Date search ○, URI search ○ (in scope)',
               spec: 'Identifies a restful operation supported by the solution.',
               url: "#{DEFS}#CapabilityStatement.rest.resource.interaction" do
      statement = capability_statement
      without = statement_types(statement).reject { |t| interaction_codes(t).include?('search-type') }.map { |t| t['type'] }
      assert without.empty?, "types without search-type: #{without.inspect}"
    end

    cited_test :ct_03_only_token_date_uri, 'Every listed search parameter is token, date or uri, besides _list and _in',
               row: 'String, reference, number, quantity, composite search ✗ (rejected with 400)',
               spec: 'Search parameters for implementations to support and/or make use of',
               url: "#{DEFS}#CapabilityStatement.rest.resource.searchParam" do
      statement = capability_statement
      from_r5 = r5_or_later?(statement)
      unserved = statement_types(statement).flat_map { |t| search_params(t) }
        .reject { |name, type| %w[token date uri].include?(type) || name == '_list' || (from_r5 && name == '_in') }
        .map { |name, type| "#{name}:#{type}" }.uniq.sort
      assert unserved.empty?, "listed parameters Cassandra does not serve: #{unserved.first(40).inspect}" \
                              "#{" (and #{unserved.size - 40} more)" if unserved.size > 40}"
    end

    cited_test :ct_04_no_text_or_content, 'No _text or _content parameter is listed',
               row: '_text, _content, _filter, chaining, _has, _include, _revinclude ✗ (_text and _content 501 by name)',
               spec: 'Search parameters for implementations to support and/or make use of',
               url: "#{DEFS}#CapabilityStatement.rest.resource.searchParam" do
      statement = capability_statement
      listed = statement_types(statement).flat_map { |t| search_params(t) }
        .map(&:first).select { |n| %w[_text _content].include?(n) }.uniq
      assert listed.empty?, "listed: #{listed.inspect}"
    end

    cited_test :ct_05_list_everywhere, 'Every resource type lists _list',
               row: 'note under the table: chain, _list and include resolution are rewritten into _id filters',
               spec: 'Search parameters for implementations to support and/or make use of',
               url: "#{DEFS}#CapabilityStatement.rest.resource.searchParam" do
      statement = capability_statement
      without = statement_types(statement).reject { |t| search_params(t).any? { |n, _| n == '_list' } }.map { |t| t['type'] }
      assert without.empty?, "types without _list: #{without.inspect}"
    end

    cited_test :ct_06_in_from_r5, '_in is listed exactly from R5',
               row: 'note under the table: _list and, from R5, _in are rewritten into an _id filter',
               spec: 'The _in parameter is defined in R5 (search.html#_in); R4 and R4B have no such parameter',
               url: 'https://hl7.org/fhir/R5/search.html#_in' do
      statement = capability_statement
      from_r5 = r5_or_later?(statement)
      wrong = statement_types(statement).reject { |t| search_params(t).any? { |n, _| n == '_in' } == from_r5 }.map { |t| t['type'] }
      assert wrong.empty?, "fhirVersion #{statement['fhirVersion']}: types whose _in listing is wrong: #{wrong.first(20).inspect}"
    end

    cited_test :ct_07_no_includes, 'No resource type lists searchInclude or searchRevInclude',
               row: '_text, _content, _filter, chaining, _has, _include, _revinclude ✗ (_include and _revinclude 501)',
               spec: 'A list of _include values supported by the server.',
               url: "#{DEFS}#CapabilityStatement.rest.resource.searchInclude" do
      statement = capability_statement
      with = statement_types(statement).select { |t| t.key?('searchInclude') || t.key?('searchRevInclude') }.map { |t| t['type'] }
      assert with.empty?, "types with includes: #{with.first(20).inspect}"
    end

    cited_test :ct_08_no_modifier_extension, 'No search parameter carries a modifier extension',
               row: ':contains, :text, :not, :missing, :of-type, :text-advanced, :above/:below on a URI ✗; :exact ✗',
               spec: 'Server SHALL reject any search request that contains is suffixed by a modifier that the server ' \
                     'does not support for that parameter.',
               url: "#{R4}/search.html#modifiers" do
      statement = capability_statement
      with = statement_types(statement).flat_map { |t| Array(t['searchParam']) }
        .select { |p| p.key?('extension') }.map { |p| p['name'] }.uniq
      assert with.empty?, "parameters with a modifier extension: #{with.first(20).inspect}"
    end

    cited_test :ct_09_batch_not_transaction, 'The system interactions list batch and not transaction',
               row: 'Batch bundles ○ (in scope); Transaction bundles, conditional operations, conditional patch ✗',
               spec: 'A coded identifier of the operation, supported by the system.',
               url: "#{DEFS}#CapabilityStatement.rest.interaction" do
      statement = capability_statement
      system = Array(statement.dig('rest', 0, 'interaction')).map { |i| i['code'] }
      assert system.include?('batch'), "system interactions #{system.inspect} lack batch"
      assert !system.include?('transaction'), "system interactions #{system.inspect} list transaction"
    end

    cited_test :ct_10_no_history, 'No history interaction is listed, on any type or the system',
               row: 'Instance, type and system history; delete history ✗',
               spec: 'Identifies a restful operation supported by the solution.',
               url: "#{DEFS}#CapabilityStatement.rest.resource.interaction" do
      statement = capability_statement
      with = statement_types(statement)
        .select { |t| interaction_codes(t).intersect?(%w[history-instance history-type]) }.map { |t| t['type'] }
      assert with.empty?, "types with a history interaction: #{with.first(20).inspect}"
      system = Array(statement.dig('rest', 0, 'interaction')).map { |i| i['code'] }
      assert !system.include?('history-system'), 'history-system is listed'
    end

    cited_test :ct_11_vread_versioned, 'Every type lists vread, readHistory true and versioning versioned',
               row: 'Versioning (vread) ○ (in scope); readHistory stays true (ADR-aacruzgon-0025)',
               spec: 'A flag for whether the server is able to return past versions as part of the vRead operation.',
               url: "#{DEFS}#CapabilityStatement.rest.resource.readHistory" do
      statement = capability_statement
      ok = lambda do |t|
        interaction_codes(t).include?('vread') && t['readHistory'] == true && t['versioning'] == 'versioned'
      end
      wrong = statement_types(statement).reject(&ok).map { |t| t['type'] }
      assert wrong.empty?, "types without vread, readHistory true or versioning versioned: #{wrong.first(20).inspect}"
    end

    cited_test :ct_12_patient_crud, 'Patient lists read, vread, create, update, patch and delete, and updateCreate',
               row: 'CRUD ○ (in scope); Versioning (vread) ○; Optimistic locking ○',
               spec: 'Identifies a restful operation supported by the solution.',
               url: "#{DEFS}#CapabilityStatement.rest.resource.interaction" do
      patient = statement_type(capability_statement, 'Patient')
      missing = %w[read vread create update patch delete] - interaction_codes(patient)
      assert missing.empty?, "Patient lacks #{missing.inspect}"
      assert patient['updateCreate'] == true, "Patient.updateCreate is #{patient['updateCreate'].inspect}"
    end

    cited_test :ct_13_no_conditional, 'Patient declares no conditional create, update or delete',
               row: 'Transaction bundles, conditional operations, conditional patch ✗',
               spec: 'A flag that indicates that the server supports conditional create.',
               url: "#{DEFS}#CapabilityStatement.rest.resource.conditionalCreate" do
      patient = statement_type(capability_statement, 'Patient')
      assert patient['conditionalCreate'] == false, "conditionalCreate is #{patient['conditionalCreate'].inspect}"
      assert patient['conditionalUpdate'] == false, "conditionalUpdate is #{patient['conditionalUpdate'].inspect}"
      assert patient['conditionalDelete'] == 'not-supported', "conditionalDelete is #{patient['conditionalDelete'].inspect}"
    end

    cited_test :ct_14_patient_control, 'Control: Patient lists _id, _lastUpdated, _profile, birthdate, identifier, typed',
               row: 'Token search ○ including _id; Date search ○ including _lastUpdated; URI search ○ (_profile)',
               spec: 'It SHALL be the same as the type in the search parameter definition.',
               url: "#{DEFS}#CapabilityStatement.rest.resource.searchParam.type" do
      patient = statement_type(capability_statement, 'Patient')
      wanted = %w[_id _lastUpdated _profile birthdate identifier]
      got = search_params(patient).filter_map { |n, t| "#{n}:#{t}" if wanted.include?(n) }.sort
      expected = %w[_id:token _lastUpdated:date _profile:uri birthdate:date identifier:token]
      assert got == expected, "Patient lists #{got.inspect}, expected #{expected.inspect}"
    end
  end
end
