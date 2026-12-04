require_relative 'lib/hfs_cassandra_test_kit/version'

Gem::Specification.new do |spec|
  spec.name          = 'hfs_cassandra_test_kit'
  spec.version       = HfsCassandraTestKit::VERSION
  spec.authors       = ['hfs-Cassandra-CS4411']
  spec.summary       = 'Inferno test kit for the Cassandra backend of the Helios FHIR Server'
  spec.description   = <<~DESCRIPTION
    Checks that an HFS server on the Cassandra backend advertises in /metadata exactly what it serves,
    serves CRUD and versioning, serves its supported searches, and refuses what it does not serve with
    its documented status and an OperationOutcome. Derived from the rejection table of
    docs/Cassandra/cassandra-discussion.md.
  DESCRIPTION
  spec.license = 'Apache-2.0'
  spec.add_dependency 'inferno_core', '~> 1.4', '>= 1.4.4'
  spec.required_ruby_version = Gem::Requirement.new('>= 3.3.6')
  spec.metadata['inferno_test_kit'] = 'true'
  spec.files = Dir['lib/**/*.rb', 'config/presets/**/*', 'execution_scripts/**/*', 'LICENSE']
  spec.require_paths = ['lib']
end
