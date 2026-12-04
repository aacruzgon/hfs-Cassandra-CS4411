require 'cgi'

module HfsCassandraTestKit
  # Group 3: the searches a Cassandra primary serves, and keyset paging that
  # follows `next` links (roadmap Step 8, "Inferno test kit", group 3). Not
  # the terminology modifiers, whose failed expansion silently widens the
  # result (coverage.md C8, HeliosSoftware/hfs#2019). Each test seeds its
  # own five Patients under a fresh `_tag`, which every search ANDs, so a
  # shared server's other data never matches. Must pass on Cassandra and on
  # PostgreSQL.
  class SupportedSearchGroup < Inferno::TestGroup
    extend CitedTests

    id :supported_search
    title '3. Supported search'
    description '`_id`, identifier with and without system, date prefixes, `_lastUpdated`, URI (`_profile`, `_source`), ' \
                'the native sort, and keyset paging through `next` links with no duplicate or missing id.'

    SEARCH = "#{R4}/search.html".freeze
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
          meta = { 'tag' => [{ 'system' => COHORT, 'code' => run_suffix }] }
          meta['profile'] = [profile] if with_profile
          meta['source'] = source if with_source
          identifier = key == 'e' ? { 'value' => "e-#{run_suffix}" } : { 'system' => SYSTEM, 'value' => "#{key}-#{run_suffix}" }
          put_resource("Patient/#{ids[key]}", { 'resourceType' => 'Patient', 'id' => ids[key], 'meta' => meta,
                                                'identifier' => [identifier], 'birthDate' => birth })
          assert_status([200, 201])
          json_body.dig('meta', 'lastUpdated')
        end
        stamps.compact.min
      end

      # The ids a search matches, by key, sorted; every page is a searchset.
      def matches(query)
        search("Patient?#{query}")
        assert_status(200)
        by_id = ids.invert
        entry_ids(assert_searchset).map { |id| by_id.fetch(id, id) }.sort
      end

      def expect_matches(query, expected)
        got = matches(query)
        assert got == expected.sort, "Patient?#{query}: matched #{got.inspect}, expected #{expected.sort.inspect}"
      end
    end

    def self.search_test(id, title, row:, spec:, url:, &body)
      cited_test(id, title, row:, spec:, url:) do
        extend Cohort

        instance_exec(&body)
      end
    end

    search_test :ss_01_id, '_id, alone and as an OR list',
                row: 'Token search ○, including _id',
                spec: 'because servers SHALL use exact match with it, there is no system for the _id parameter. ' \
                      'Note that matches on _id are always case sensitive.',
                url: "#{SEARCH}#id" do
      seed_cohort
      expect_matches("_id=#{ids['a']}", %w[a])
      expect_matches("_id=#{ids['a']},#{ids['b']}", %w[a b])
      expect_matches("_id=#{ids['a'].upcase}", [])
    end

    search_test :ss_02_identifier, 'identifier as system|code, code, |code and system|',
                row: 'Token search ○ (in scope)',
                spec: '[parameter]=[system]|[code]: the value of [code] matches a Coding.code or Identifier.value, and ' \
                      'the value of [system] matches the system property of the Identifier or Coding',
                url: "#{SEARCH}#token" do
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
                row: 'Date search ○ (in scope)',
                spec: 'eq: the range of the search value fully contains the range of the target value',
                url: "#{SEARCH}#prefix" do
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
                row: 'Date search ○, including _lastUpdated',
                spec: 'The search parameter _lastUpdated can be used to select resources based on the last time they ' \
                      'were changed',
                url: "#{SEARCH}#lastUpdated" do
      first = seed_cohort
      assert first, 'the seeded resources have no meta.lastUpdated'
      expect_matches("_lastUpdated=ge#{CGI.escape(first)}&#{cohort_tag}", %w[a b c d e])
      expect_matches("_lastUpdated=lt#{CGI.escape(first)}&#{cohort_tag}", [])
      expect_matches("_lastUpdated=gt2000-01-01&#{cohort_tag}", %w[a b c d e])
    end

    search_test :ss_05_uri, 'URI: _profile and _source match the whole URI',
                row: 'URI search ○ (in scope: _profile and _source)',
                spec: 'By default, matches are precise (e.g. case, accent, and escape) sensitive, and the entire URI must match.',
                url: "#{SEARCH}#uri" do
      seed_cohort
      expect_matches("_profile=#{CGI.escape(profile)}", %w[a c])
      expect_matches("_source=#{CGI.escape(source)}", %w[b c])
      expect_matches("_profile=#{CGI.escape(profile.sub(%r{/profile\z}, '/'))}", [])
      expect_matches("_profile=#{CGI.escape(profile.upcase)}", [])
    end

    search_test :ss_06_native_sort, '_sort=-_lastUpdated, the native order, is served newest first',
                row: 'Offset pagination; single- and multi-field sorting ✗: _sort is accepted only when it equals the native order',
                spec: 'Servers can choose how to sort the return results, though they SHOULD honor the _sort parameter.',
                url: "#{SEARCH}#conformance" do
      seed_cohort
      search("Patient?#{cohort_tag}&_sort=-_lastUpdated")
      assert_status(200)
      bundle = assert_searchset
      stamps = Array(bundle['entry']).map { |e| e.dig('resource', 'meta', 'lastUpdated') }
      assert stamps.size == 5, "matched #{stamps.size}, expected 5"
      assert stamps == stamps.sort.reverse, "not newest first: #{stamps.inspect}"
    end

    search_test :ss_07_paging, 'Keyset paging: _count=2 through next links gives every id once',
                row: 'Cursor (keyset) pagination ○ (in scope)',
                spec: 'Servers SHOULD support paging for the results of a search or history interaction, and if they do, ' \
                      'they SHALL conform to this method',
                url: "#{R4}/http.html#paging" do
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
