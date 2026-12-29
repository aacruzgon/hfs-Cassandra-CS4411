require 'cgi'

module HfsCassandraTestKit
  # Group 3: the searches a Cassandra primary serves, and keyset paging that
  # follows `next` links (roadmap Step 8, "Inferno test kit", group 3). Not
  # the terminology modifiers: since HeliosSoftware/hfs#3466 a failed
  # expansion is an error under `Prefer: handling=strict`, and otherwise a
  # 200 with a wider result and a warning entry that names the dropped
  # parameter (coverage.md C8). Each test seeds its
  # own five Patients under a fresh `_tag`, which every search ANDs, so a
  # shared server's other data never matches. Must pass on Cassandra and on
  # PostgreSQL.
  #
  # Searches use the generic `get` (Inferno HTTP requests) rather than
  # fhir_search, so the URL is exactly the one the test names: fhir_search
  # builds the query itself from a params Hash, and these tests need exact
  # URLs, a repeated key (FHIR's AND) among them. Seeding uses fhir_update.
  class SupportedSearchGroup < Inferno::TestGroup
    extend CitedTests

    id :supported_search
    title '3. Supported search'
    description '`_id`, identifier with and without system, date prefixes, `_lastUpdated`, URI (`_profile`, `_source`), ' \
                'the native sort, and keyset paging through `next` links with no duplicate or missing id.'

    SEARCH = "#{R4}/search.html".freeze
    PAGING = Spec.new('SHOULD (paging) and SHALL (the method)',
                      'Servers SHOULD support paging for the results of a search or history interaction, and if they do, ' \
                      'they SHALL conform to this method', "#{R4}/http.html#paging").freeze
    SYSTEM = 'urn:hfs-inferno-kit:mrn'.freeze
    COHORT = 'urn:hfs-inferno-kit:cohort'.freeze

    module Cohort
      def ids
        @ids ||= %w[a b c d e].to_h { |k| [k, "ss-#{k}-#{run_suffix}"] }
      end

      def profile
        "http://example.org/hfs-inferno-kit/#{run_suffix}/profile"
      end

      def source
        "urn:hfs-inferno-kit:#{run_suffix}:source"
      end

      def cohort_tag
        "_tag=#{CGI.escape("#{COHORT}|#{run_suffix}")}"
      end

      # a 1960-01-15 profile; b 1985-06-20 source; c 2000-02-29 profile and
      # source; d 2000-12-31; e 1945-05-08 with an identifier that has no
      # system. Returns the earliest meta.lastUpdated the server gave them.
      def seed_cohort
        rows = { 'a' => ['1960-01-15', true, false], 'b' => ['1985-06-20', false, true],
                 'c' => ['2000-02-29', true, true], 'd' => ['2000-12-31', false, false],
                 'e' => ['1945-05-08', false, false] }
        stamps = rows.map do |key, (birth, with_profile, with_source)|
          meta = { tag: [{ system: COHORT, code: run_suffix }] }
          meta[:profile] = [profile] if with_profile
          meta[:source] = source if with_source
          identifier = key == 'e' ? { value: "e-#{run_suffix}" } : { system: SYSTEM, value: "#{key}-#{run_suffix}" }
          fhir_update(FHIR::Patient.new(id: ids[key], meta:, identifier: [identifier], birthDate: birth), ids[key])
          assert_response_status([200, 201])
          resource.meta&.lastUpdated
        end
        stamps.compact.min
      end

      # Every page of a search, following `next` links, so the result does not
      # depend on the server's default page size; every page is a searchset.
      def all_pages(query)
        bundles = []
        url = "Patient?#{query}"
        while url
          assert bundles.size < 10, "more than 10 pages for Patient?#{query}; last link #{url}"
          search(url)
          assert_status(200)
          bundles << assert_searchset
          url = Array(bundles.last['link']).find { |l| l['relation'] == 'next' }&.dig('url')
        end
        bundles
      end

      # The ids a search matches, by key, sorted, over every page.
      def matches(query)
        by_id = ids.invert
        all_pages(query).flat_map { |bundle| entry_ids(bundle) }.map { |id| by_id.fetch(id, id) }.sort
      end

      def expect_matches(query, expected)
        got = matches(query)
        assert got == expected.sort, "Patient?#{query}: matched #{got.inspect}, expected #{expected.sort.inspect}"
      end
    end

    # One row of the prefix table in search.html#prefix: the second column,
    # the meaning for a value with a range, such as a date.
    def self.prefix(code, quote)
      Spec.new("descriptive, prefix #{code}", quote, "#{SEARCH}#prefix")
    end

    def self.search_test(id, title, **, &body)
      cited_test(id, title, **) do
        extend Cohort

        instance_exec(&body)
      end
    end

    search_test :ss_01_id, '_id, alone and as an OR list',
                specs: Spec.new('SHALL', 'Note that although the _id parameter has a type of token, because servers SHALL use ' \
                                         'exact match with it, there is no system for the _id parameter. Note that matches on ' \
                                         '_id are always case sensitive.', "#{SEARCH}#id") do
      seed_cohort
      expect_matches("_id=#{ids['a']}", %w[a])
      expect_matches("_id=#{ids['a']},#{ids['b']}", %w[a b])
      expect_matches("_id=#{ids['a'].upcase}", [])
    end

    search_test :ss_02_identifier, 'identifier as system|code, code, |code and system|',
                specs: [Spec.new('descriptive', '[parameter]=[code]: the value of [code] matches a Coding.code or ' \
                                                'Identifier.value irrespective of the value of the system property',
                                 "#{SEARCH}#token"),
                        Spec.new('descriptive', '[parameter]=[system]|[code]: the value of [code] matches a Coding.code or ' \
                                                'Identifier.value, and the value of [system] matches the system property ' \
                                                'of the Identifier or Coding', "#{SEARCH}#token"),
                        Spec.new('descriptive', '[parameter]=|[code]: the value of [code] matches a Coding.code or ' \
                                                'Identifier.value, and the Coding/Identifier has no system property',
                                 "#{SEARCH}#token"),
                        Spec.new('descriptive', '[parameter]=[system]|: any element where the value of [system] matches ' \
                                                'the system property of the Identifier or Coding', "#{SEARCH}#token")] do
      seed_cohort
      pipe = '%7C'
      expect_matches("identifier=#{SYSTEM}#{pipe}a-#{run_suffix}", %w[a])
      expect_matches("identifier=a-#{run_suffix}", %w[a])
      expect_matches("identifier=#{pipe}e-#{run_suffix}", %w[e])
      expect_matches("identifier=#{pipe}a-#{run_suffix}", [])
      expect_matches("identifier=#{SYSTEM}#{pipe}e-#{run_suffix}", [])
      expect_matches("identifier=#{SYSTEM}#{pipe}&#{cohort_tag}", %w[a b c d])
    end

    search_test :ss_03_date_prefixes, 'birthdate with eq, ne, gt, lt, ge, le, sa and eb, and partial dates',
                specs: [prefix('eq', 'the range of the search value fully contains the range of the target value'),
                        prefix('ne', 'the range of the search value does not fully contain the range of the target value'),
                        prefix('gt', 'the range above the search value intersects (i.e. overlaps) with the range of the ' \
                                     'target value'),
                        prefix('lt', 'the range below the search value intersects (i.e. overlaps) with the range of the ' \
                                     'target value'),
                        prefix('ge', 'the range above the search value intersects (i.e. overlaps) with the range of the ' \
                                     'target value, or the range of the search value fully contains the range of the ' \
                                     'target value'),
                        prefix('le', 'the range below the search value intersects (i.e. overlaps) with the range of the ' \
                                     'target value or the range of the search value fully contains the range of the ' \
                                     'target value'),
                        prefix('sa', 'the range of the search value does not overlap with the range of the target value, ' \
                                     'and the range above the search value contains the range of the target value'),
                        # The R4 page reads "does overlap not with"; the quote keeps its words.
                        prefix('eb', 'the range of the search value does overlap not with the range of the target ' \
                                     'value, and the range below the search value contains the range of the target value'),
                        Spec.new('descriptive', 'If a parameter repeats, such as /Patient?language=FR&language=NL, then this ' \
                                                'matches a patient who speaks both languages.', "#{SEARCH}#combining")] do
      seed_cohort
      {
        'birthdate=1985' => %w[b], 'birthdate=eq2000' => %w[c d], 'birthdate=2000-02' => %w[c],
        'birthdate=ne1985-06-20' => %w[a c d e], 'birthdate=gt2000-02-29' => %w[d],
        'birthdate=lt1985-06-20' => %w[a e], 'birthdate=ge2000-02-29' => %w[c d],
        'birthdate=le1985-06-20' => %w[a b e], 'birthdate=sa2000-01-01' => %w[c d],
        'birthdate=eb1960-01-16' => %w[a e], 'birthdate=ge1960&birthdate=lt2000' => %w[a b],
        'birthdate=1985,1945' => %w[b e]
      }.each { |query, expected| expect_matches("#{query}&#{cohort_tag}", expected) }
    end

    search_test :ss_04_last_updated, '_lastUpdated with ge and lt around the seed',
                specs: Spec.new('descriptive', 'The search parameter _lastUpdated can be used to select resources based on ' \
                                               'the last time they were changed', "#{SEARCH}#lastUpdated") do
      first = seed_cohort
      assert first, 'the seeded resources have no meta.lastUpdated'
      expect_matches("_lastUpdated=ge#{CGI.escape(first)}&#{cohort_tag}", %w[a b c d e])
      expect_matches("_lastUpdated=lt#{CGI.escape(first)}&#{cohort_tag}", [])
      expect_matches("_lastUpdated=gt2000-01-01&#{cohort_tag}", %w[a b c d e])
    end

    search_test :ss_05_uri, 'URI: _profile and _source match the whole URI',
                specs: Spec.new('descriptive', 'By default, matches are precise (e.g. case, accent, and escape) sensitive, ' \
                                               'and the entire URI must match.', "#{SEARCH}#uri") do
      seed_cohort
      expect_matches("_profile=#{CGI.escape(profile)}", %w[a c])
      expect_matches("_source=#{CGI.escape(source)}", %w[b c])
      expect_matches("_profile=#{CGI.escape(profile.sub(%r{/profile\z}, '/'))}", [])
      expect_matches("_profile=#{CGI.escape(profile.upcase)}", [])
    end

    search_test :ss_06_native_sort, '_sort=-_lastUpdated, the native order, is served newest first',
                specs: Spec.new('SHOULD', 'Servers can choose how to sort the return results, though they SHOULD honor ' \
                                          'the _sort parameter.', "#{SEARCH}#conformance"),
                design: 'the spec lets a server choose its order; that `-_lastUpdated` is honoured newest first is ' \
                        'the design\'s native order ("Each search has one native order: `(last_updated DESC, id DESC)`"), ' \
                        'so the kit fails a server that answers it in another order.' do
      seed_cohort
      entries = all_pages("#{cohort_tag}&_sort=-_lastUpdated").flat_map { |bundle| Array(bundle['entry']) }
      stamps = entries.map { |e| e.dig('resource', 'meta', 'lastUpdated') }
      assert stamps.size == 5, "matched #{stamps.size}, expected 5"
      assert stamps == stamps.sort.reverse, "not newest first: #{stamps.inspect}"
    end

    search_test :ss_07_paging, 'Keyset paging: _count=2 through next links gives every id once',
                specs: [PAGING,
                        Spec.new('SHALL NOT', 'Servers SHALL NOT return more resources than requested, even if they don\'t ' \
                                              'support paging, but may return less than the client requested.',
                                 "#{SEARCH}#count")],
                design: 'the spec gives the paging method (page links) but no sentence that the pages together hold ' \
                        'each match exactly once; no duplicate and no missing id is the roadmap\'s keyset-paging check ' \
                        '(Step 8, "Inferno test kit", group 3). Nothing is written while the test pages.' do
      seed_cohort
      url = "Patient?#{cohort_tag}&_count=2"
      seen = []
      pages = 0
      while url
        pages += 1
        assert pages <= 10, "more than 10 pages for 5 resources; last link #{url}"
        get(url, headers: { 'Accept' => 'application/fhir+json' })
        assert_status(200)
        bundle = assert_searchset
        page = entry_ids(bundle)
        assert page.size <= 2, "page #{pages} has #{page.size} matches, more than _count=2"
        seen.concat(page)
        url = Array(bundle['link']).find { |l| l['relation'] == 'next' }&.dig('url')
      end
      dupes = seen.tally.select { |_, n| n > 1 }.keys
      assert dupes.empty?, "ids on more than one page: #{dupes.inspect}"
      missing = ids.values - seen
      assert missing.empty?, "ids on no page: #{missing.inspect}"
      extra = seen - ids.values
      assert extra.empty?, "ids that are not the cohort's: #{extra.inspect}"
      assert pages >= 3, "5 matches at _count=2 came in #{pages} pages"
    end
  end
end
