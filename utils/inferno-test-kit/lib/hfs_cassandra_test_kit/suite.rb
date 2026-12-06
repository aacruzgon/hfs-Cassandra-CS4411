require_relative 'rows'
require_relative 'helpers'
require_relative 'groups/capability_truth'
require_relative 'groups/crud_versioning'
require_relative 'groups/supported_search'
require_relative 'groups/declared_rejections'

module HfsCassandraTestKit
  class Suite < Inferno::TestSuite
    id :hfs_cassandra
    title 'HFS Cassandra backend'
    short_title 'HFS Cassandra'
    version VERSION

    description <<~DESCRIPTION
      Checks an HFS server on the Cassandra backend against what the project's design says it serves and
      refuses. Each test is written from one row of the rejection table in
      `docs/Cassandra/cassandra-discussion.md` ("Scope: the Cassandra column of the capability matrix")
      and cites the FHIR R4 sentence it enforces. No test calls profile validation, so the kit runs
      without the validator service.

      Run against PostgreSQL, groups 2 and 3 must pass too (a check on the kit); groups 1 and 4 assert
      Cassandra's capability set and rejections, so they fail there by design.
    DESCRIPTION

    input :url, title: 'FHIR server base URL', description: 'The HFS base URL, for example http://127.0.0.1:58080'

    # Both clients point at the same base (Inferno docs, "Making Requests"):
    # fhir_client for the FHIR interactions (fhir_read, fhir_create, ...),
    # http_client for the generic get/post/put a test uses when it must send
    # an exact URL or a header the FHIR methods cannot.
    fhir_client do
      url :url
    end

    http_client do
      url :url
    end

    group from: :capability_truth
    group from: :crud_versioning
    group from: :supported_search
    group from: :declared_rejections
  end
end
