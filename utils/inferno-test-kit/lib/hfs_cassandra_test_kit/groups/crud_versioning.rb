module HfsCassandraTestKit
  # Group 2: create, read, update, vread, If-Match mismatch 412, delete then
  # read 410 (roadmap Step 8, "Inferno test kit", group 2). Every test makes
  # its own Patient, so each runs alone from the UI. Must pass on Cassandra
  # and on PostgreSQL. The tests use Inferno's FHIR request methods
  # (fhir_create, fhir_read, fhir_vread, fhir_update, fhir_delete,
  # fhir_transaction); they use the generic `post` and `put` only where the
  # request must carry something those methods cannot send, which each says.
  class CrudVersioningGroup < Inferno::TestGroup
    extend CitedTests

    id :crud_versioning
    title '2. CRUD and versioning'
    description 'Create, read, update, vread, an If-Match mismatch (412), delete then read (410), and a batch.'

    HTTP = "#{R4}/http.html".freeze
    READ_410 = Spec.new('descriptive', 'a GET for a deleted resource returns a 410 status code, whereas a GET for an ' \
                                       'unknown resource returns 404', "#{HTTP}#read").freeze
    UPDATE_STATUS = Spec.new('SHALL', 'If the interaction is successful, the server SHALL return either a 200 OK HTTP ' \
                                      'status code if the resource was updated, or a 201 Created status code if the ' \
                                      'resource was created (or brought back to life/re-created), with a Last-Modified ' \
                                      'header, and an ETag header which contains the new versionId of the resource.',
                             "#{HTTP}#update").freeze
    PUT_FOR_IF_MATCH = 'the generic `put` (Inferno HTTP Client API), because `fhir_update` takes no headers and the ' \
                       'test must send `If-Match`.'.freeze

    module Patients
      def patient(family, id: nil)
        FHIR::Patient.new(id:, name: [{ family: }],
                          identifier: [{ system: 'urn:hfs-inferno-kit:crud', value: "#{family}-#{run_suffix}" }])
      end

      # fhir_create a Patient and return its id and version id.
      def create_patient(family)
        fhir_create(patient(family))
        assert_response_status(201)
        assert_resource_type(:patient)
        assert resource.id, 'create answered a Patient with no id'
        vid = resource.meta&.versionId
        assert vid.to_s != '', 'create answered a Patient with no meta.versionId'
        [resource.id, vid]
      end

      def put_patient(id, family, if_match: nil)
        headers = if_match ? { 'If-Match' => %(W/"#{if_match}") } : {}
        put_resource("Patient/#{id}", patient(family, id:).to_hash, headers:)
      end

      def etag_version(req = request)
        header('etag', req).to_s[%r{\AW/"([^"]+)"\z}, 1]
      end
    end

    def self.crud_test(id, title, **, &body)
      cited_test(id, title, **) do
        extend Patients

        instance_exec(&body)
      end
    end

    crud_test :cv_01_create, 'Create: 201, server-assigned id, Location with the version',
              specs: [Spec.new('SHALL', 'The server returns a 201 Created HTTP status code, and SHALL also return a ' \
                                        'Location header which contains the new Logical Id and Version Id of the created ' \
                                        'resource version', "#{HTTP}#create"),
                      Spec.new('SHALL', 'If an id is provided, the server SHALL ignore it.', "#{HTTP}#create")],
              inferno: 'the generic `post`, so the body carries the client-chosen id exactly as written.' do
      sent_id = "client-chosen-#{run_suffix}"
      post_resource('Patient', patient('Create', id: sent_id).to_hash)
      assert_status(201)
      body = json_body
      id = body['id']
      assert id && id != sent_id, "the server kept the client's id #{sent_id.inspect}"
      vid = body.dig('meta', 'versionId')
      assert vid, 'the created resource has no meta.versionId'
      location = header('location').to_s
      assert location.match?(%r{Patient/#{Regexp.escape(id)}/_history/#{Regexp.escape(vid)}\z}),
             "Location #{location.inspect} is not [base]/Patient/#{id}/_history/#{vid}"
    end

    crud_test :cv_02_read, 'Read: 200, the same id, ETag W/"vid"',
              specs: [Spec.new('SHALL', 'The returned resource SHALL have an id element with a value that is the [id].',
                               "#{HTTP}#read"),
                      Spec.new('SHOULD', 'Servers SHOULD return an ETag header with the versionId of the resource (if ' \
                                         'versioning is supported) and a Last-Modified header.', "#{HTTP}#read")],
              design: 'the ETag is a SHOULD in the spec; the kit fails a server without it because the design ' \
                      'requires it ("Optimistic locking": "The ETag is the weak version id, `W/\"vid\"`", in ' \
                      '"What the FHIR specification requires"), and If-Match depends on it.' do
      id, vid = create_patient('Read')
      fhir_read(:patient, id)
      assert_response_status(200)
      assert_resource_type(:patient)
      assert resource.id == id, "read returned id #{resource.id.inspect}, expected #{id}"
      assert resource.name.first&.family == 'Read', 'read returned other content than was created'
      etag = etag_version
      assert etag, "ETag #{header('etag').inspect} is not a weak version id, W/\"#{vid}\""
      assert etag == vid, "ETag #{header('etag').inspect}, expected W/\"#{vid}\""
    end

    crud_test :cv_03_update, 'Update with a matching If-Match: 200 and a new version',
              specs: [UPDATE_STATUS,
                      Spec.new('descriptive', 'If the version id given in the If-Match header does not match, the server ' \
                                              'returns a 412 Precondition Failed status code instead of updating the ' \
                                              'resource.', "#{HTTP}#concurrency")],
              inferno: PUT_FOR_IF_MATCH do
      id, vid = create_patient('Before')
      put_patient(id, 'After', if_match: vid)
      assert_status(200)
      new_vid = json_body.dig('meta', 'versionId')
      assert new_vid && new_vid != vid, "update kept versionId #{new_vid.inspect}"
      assert etag_version == new_vid, "ETag #{header('etag').inspect}, expected W/\"#{new_vid}\""
      fhir_read(:patient, id)
      assert resource.name.first&.family == 'After', 'a read after the update does not show it'
    end

    crud_test :cv_04_vread, 'Vread returns each version as it was',
              specs: Spec.new('SHALL', 'The returned resource SHALL have an id element with a value that is the [id], ' \
                                       'and a meta.versionId element with a value of [vid].', "#{HTTP}#vread") do
      id, vid1 = create_patient('First')
      fhir_update(patient('Second', id:), id)
      assert_response_status(200)
      vid2 = resource.meta&.versionId
      assert vid2.to_s != '' && vid2 != vid1, "the update answered versionId #{vid2.inspect} after the create's #{vid1.inspect}"
      { vid1 => 'First', vid2 => 'Second' }.each do |vid, family|
        fhir_vread(:patient, id, vid)
        assert_response_status(200)
        assert_resource_type(:patient)
        assert resource.id == id && resource.meta&.versionId == vid,
               "vread #{vid} answered id #{resource.id.inspect}, versionId #{resource.meta&.versionId.inspect}"
        assert resource.name.first&.family == family, "vread #{vid} has family #{resource.name.first&.family}"
      end
    end

    crud_test :cv_05_if_match_412, 'Update with a stale If-Match: 412 with an OperationOutcome, and nothing changes',
              specs: [Spec.new('descriptive', 'If the version id given in the If-Match header does not match, the server ' \
                                              'returns a 412 Precondition Failed status code instead of updating the ' \
                                              'resource.', "#{HTTP}#concurrency"),
                      Spec.new('SHOULD', 'Any of these errors SHOULD be accompanied by an OperationOutcome resource ' \
                                         'providing additional detail concerning the issue.', "#{HTTP}#rejecting-updates")],
              inferno: PUT_FOR_IF_MATCH,
              design: 'the OperationOutcome is a SHOULD in the spec; the kit requires it as HFS\'s convention ' \
                      '(the repository\'s CLAUDE.md: "Server returns appropriate HTTP status codes and FHIR ' \
                      'OperationOutcomes for errors"). The design\'s row says only "An `If-Match` mismatch returns ' \
                      '412 and changes nothing".' do
      id, vid1 = create_patient('Current')
      fhir_update(patient('Current2', id:), id)
      assert_response_status(200)
      vid2 = resource.meta&.versionId
      put_patient(id, 'Stale', if_match: vid1)
      assert_status(412)
      assert_outcome
      fhir_read(:patient, id)
      assert resource.meta&.versionId == vid2 && resource.name.first&.family == 'Current2',
             'the refused update changed the resource'
    end

    crud_test :cv_06_delete_then_410, 'Delete: 200 or 204, then a read answers 410',
              specs: [Spec.new('should (lower case)', 'Upon successful deletion, or if the resource does not exist at all, ' \
                                                      'the server should return either a 200 OK if the response contains ' \
                                                      'a payload, or a 204 No Content with no response payload, or a 202 ' \
                                                      'Accepted if the server wishes to be non-commital about the outcome ' \
                                                      'of the delete.', "#{HTTP}#delete"),
                      Spec.new('descriptive', 'A delete interaction means that subsequent non-version specific reads of a ' \
                                              'resource return a 410 HTTP status code', "#{HTTP}#delete")],
              design: 'the kit accepts 200 or 204 and not 202, because HFS deletes synchronously: ' \
                      '`crates/rest/src/handlers/delete.rs` answers 204, or 200 with an OperationOutcome under ' \
                      '`Prefer: return=OperationOutcome`.' do
      id, = create_patient('Deleted')
      fhir_delete(:patient, id)
      assert_response_status([200, 204])
      fhir_read(:patient, id)
      assert_response_status(410)
    end

    crud_test :cv_07_unknown_404, 'Control: a read of an unknown id answers 404',
              specs: READ_410 do
      fhir_read(:patient, "never-created-#{run_suffix}")
      assert_response_status(404)
    end

    crud_test :cv_08_vread_deleted_410, 'Vread of the deleted version answers 410; the version before it is still 200',
              specs: Spec.new('should (lower case)', 'If the version referred to is actually one where the resource was ' \
                                                     'deleted, the server should return a 410 status code.',
                              "#{HTTP}#vread"),
              design: 'the kit takes the deleted version\'s id as the created one plus 1, which is how HFS numbers ' \
                      'versions; the spec says "The Version Id ("vid") is an opaque identifier" (http.html#vread).' do
      id, vid1 = create_patient('VreadDeleted')
      fhir_delete(:patient, id)
      assert_response_status([200, 204])
      fhir_vread(:patient, id, vid1)
      assert_response_status(200)
      fhir_vread(:patient, id, (Integer(vid1) + 1).to_s)
      assert_response_status(410)
    end

    crud_test :cv_09_revive, 'Update after delete brings the resource back: 201, then a read answers 200',
              specs: UPDATE_STATUS do
      id, = create_patient('Revived')
      fhir_delete(:patient, id)
      assert_response_status([200, 204])
      fhir_update(patient('Revived2', id:), id)
      assert_response_status(201)
      fhir_read(:patient, id)
      assert_response_status(200)
      assert resource.name.first&.family == 'Revived2', 'the revived resource has other content'
    end

    crud_test :cv_10_batch, 'Batch: 200, a batch-response with one status per entry, in order',
              specs: [Spec.new('descriptive', 'When processing the batch, the HTTP response code is 200 Ok if the batch was ' \
                                              'processed correctly, regardless of the success of the operations within the ' \
                                              'Batch.', "#{HTTP}#brules"),
                      Spec.new('SHALL', 'For a batch, or a successful transaction, the response the server SHALL return a ' \
                                        'Bundle with type set to batch-response or transaction-response that contains one ' \
                                        'entry for each entry in the request, in the same order, with the outcome of ' \
                                        'processing the entry.', "#{HTTP}#transaction-response")],
              inferno: '`fhir_transaction`, which the Inferno docs give for batch and transaction Bundles.' do
      id = "batch-#{run_suffix}"
      bundle = FHIR::Bundle.new(
        type: 'batch',
        entry: [
          { resource: patient('Batch', id:), request: { method: 'PUT', url: "Patient/#{id}" } },
          { request: { method: 'GET', url: "Patient/never-created-#{run_suffix}" } }
        ]
      )
      fhir_transaction(bundle)
      assert_response_status(200)
      assert_resource_type(:bundle)
      assert resource.type == 'batch-response', "Bundle.type is #{resource.type.inspect}"
      statuses = resource.entry.map { |e| e.response&.status.to_s[0, 3] }
      assert statuses == %w[201 404], "entry statuses #{statuses.inspect}, expected [\"201\", \"404\"]"
      fhir_read(:patient, id)
      assert_response_status(200)
    end
  end
end
