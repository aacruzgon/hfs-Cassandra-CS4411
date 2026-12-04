require_relative 'version'

module HfsCassandraTestKit
  class Metadata < Inferno::TestKit
    id :hfs_cassandra_test_kit
    title 'HFS Cassandra backend test kit'
    description <<~DESCRIPTION
      Capability truth, CRUD and versioning, supported search and declared rejections for the Helios FHIR
      Server on its Cassandra 5.0 backend (CS 4411 group project, roadmap Step 8, row 8.7).
    DESCRIPTION
    suite_ids [:hfs_cassandra]
    tags []
    last_updated LAST_UPDATED
    version VERSION
    maturity 'Low'
    authors ['hfs-Cassandra-CS4411']
    repo 'https://github.com/aacruzgon/hfs-Cassandra-CS4411'
  end
end
