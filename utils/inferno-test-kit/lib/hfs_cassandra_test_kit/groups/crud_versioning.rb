module HfsCassandraTestKit
  # Group 2: create, read, update, vread, If-Match mismatch 412, delete then
  # read 410 (roadmap Step 8, "Inferno test kit", group 2). Every test makes
  # its own Patient, so each runs alone from the UI. Must pass on Cassandra
  # and on PostgreSQL.
  class CrudVersioningGroup < Inferno::TestGroup
    extend CitedTests

    id :crud_versioning
    title '2. CRUD and versioning'
    description 'Create, read, update, vread, an If-Match mismatch (412), delete then read (410), and a batch.'

    HTTP = "#{R4}/http.html".freeze

    module Patients
      def patient_body(family, id: nil)
        body = { 'resourceType' => 'Patient', 'name' => [{ 'family' => family }],
                 'identifier' => [{ 'system' => 'urn:hfs-inferno-kit:crud', 'value' => "#{family}-#{run_suffix}" }] }
        body['id'] = id if id
        body
      end

      # POST a Patient and return its id and version id from the response.
      def create_patient(family)
        post_resource('Patient', patient_body(family))
        assert_status(201)
        body = json_body
        assert body.is_a?(Hash) && body['id'], "create answered no resource body: #{request.response_body.to_s[0, 200]}"
        [body['id'], body.dig('meta', 'versionId')]
      end

      def etag_version(req = request)
        header('etag', req).to_s[%r{\AW/"([^"]+)"\z}, 1]
      end
    end

    def self.crud_test(id, title, row:, spec:, url:, &body)
      cited_test(id, title, row:, spec:, url:) do
        extend Patients

        instance_exec(&body)
      end
    end

    crud_test :cv_01_create, 'Create: 201, server-assigned id, Location with the version',
              row: 'CRUD ○ (in scope)',
              spec: 'The server returns a 201 Created HTTP status code, and SHALL also return a Location header which ' \
                    'contains the new Logical Id and Version Id of the created resource version',
              url: "#{HTTP}#create" do
      sent_id = "client-chosen-#{run_suffix}"
      post_resource('Patient', patient_body('Create', id: sent_id))
      assert_status(201)
      body = json_body
      id = body['id']
      assert id && id != sent_id, "the server kept the client's id #{sent_id.inspect} (http.html#create: SHALL ignore it)"
      vid = body.dig('meta', 'versionId')
      assert vid, 'the created resource has no meta.versionId'
      location = header('location').to_s
      assert location.match?(%r{Patient/#{Regexp.escape(id)}/_history/#{Regexp.escape(vid)}\z}),
             "Location #{location.inspect} is not [base]/Patient/#{id}/_history/#{vid}"
    end

    crud_test :cv_02_read, 'Read: 200, the same id, ETag W/"vid"',
              row: 'CRUD ○ (in scope)',
              spec: 'The returned resource SHALL have an id element with a value that is the [id].',
              url: "#{HTTP}#read" do
      id, vid = create_patient('Read')
      get("Patient/#{id}")
      assert_status(200)
      assert json_body['id'] == id, "read returned id #{json_body['id'].inspect}, expected #{id}"
      assert json_body.dig('name', 0, 'family') == 'Read', 'read returned other content than was created'
      assert etag_version == vid, "ETag #{header('etag').inspect}, expected W/\"#{vid}\""
    end

    crud_test :cv_03_update, 'Update with a matching If-Match: 200 and a new version',
              row: 'CRUD ○; Optimistic locking ○ (in scope)',
              spec: 'If the interaction is successful, the server SHALL return either a 200 OK HTTP status code if the ' \
                    'resource was updated, or a 201 Created status code if the resource was created',
              url: "#{HTTP}#update" do
      id, vid = create_patient('Before')
      put_resource("Patient/#{id}", patient_body('After', id:), headers: { 'If-Match' => %(W/"#{vid}") })
      assert_status(200)
      new_vid = json_body.dig('meta', 'versionId')
      assert new_vid && new_vid != vid, "update kept versionId #{new_vid.inspect}"
      assert etag_version == new_vid, "ETag #{header('etag').inspect}, expected W/\"#{new_vid}\""
      get("Patient/#{id}")
      assert json_body.dig('name', 0, 'family') == 'After', 'a read after the update does not show it'
    end

    crud_test :cv_04_vread, 'Vread returns each version as it was',
              row: 'Versioning (vread) ○ (in scope)',
              spec: 'The returned resource SHALL have an id element with a value that is the [id], and a meta.versionId ' \
                    'element with a value of [vid].',
              url: "#{HTTP}#vread" do
      id, vid1 = create_patient('First')
      put_resource("Patient/#{id}", patient_body('Second', id:))
      assert_status(200)
      vid2 = json_body.dig('meta', 'versionId')
      { vid1 => 'First', vid2 => 'Second' }.each do |vid, family|
        get("Patient/#{id}/_history/#{vid}")
        assert_status(200)
        assert json_body['id'] == id && json_body.dig('meta', 'versionId') == vid,
               "vread #{vid} answered id #{json_body['id'].inspect}, versionId #{json_body.dig('meta', 'versionId').inspect}"
        assert json_body.dig('name', 0, 'family') == family, "vread #{vid} has family #{json_body.dig('name', 0, 'family')}"
      end
    end

    crud_test :cv_05_if_match_412, 'Update with a stale If-Match: 412 with an OperationOutcome, and nothing changes',
              row: 'Optimistic locking ○: If-Match mismatch is 412 at the REST layer',
              spec: 'If the version id given in the If-Match header does not match, the server returns a 412 ' \
                    'Precondition Failed status code instead of updating the resource.',
              url: "#{HTTP}#concurrency" do
      id, vid1 = create_patient('Current')
      put_resource("Patient/#{id}", patient_body('Current2', id:))
      assert_status(200)
      vid2 = json_body.dig('meta', 'versionId')
      put_resource("Patient/#{id}", patient_body('Stale', id:), headers: { 'If-Match' => %(W/"#{vid1}") })
      assert_status(412)
      assert_outcome
      get("Patient/#{id}")
      assert json_body.dig('meta', 'versionId') == vid2 && json_body.dig('name', 0, 'family') == 'Current2',
             'the refused update changed the resource'
    end

    crud_test :cv_06_delete_then_410, 'Delete: 200 or 204, then a read answers 410',
              row: 'CRUD ○ (in scope); a read after delete returns 410 Gone',
              spec: 'a GET for a deleted resource returns a 410 status code, whereas a GET for an unknown resource returns 404',
              url: "#{HTTP}#read" do
      id, = create_patient('Deleted')
      delete("Patient/#{id}")
      assert_status([200, 204])
      get("Patient/#{id}")
      assert_status(410)
    end

    crud_test :cv_07_unknown_404, 'Control: a read of an unknown id answers 404',
              row: 'CRUD ○ (in scope); an unknown id returns 404',
              spec: 'a GET for a deleted resource returns a 410 status code, whereas a GET for an unknown resource returns 404',
              url: "#{HTTP}#read" do
      get("Patient/never-created-#{run_suffix}")
      assert_status(404)
    end

    crud_test :cv_08_vread_deleted_410, 'Vread of the deleted version answers 410; the version before it is still 200',
              row: 'Versioning (vread) ○; vread: "A deleted version should return a 410"',
              spec: 'If the version referred to is actually one where the resource was deleted, the server should ' \
                    'return a 410 status code.',
              url: "#{HTTP}#vread" do
      id, vid1 = create_patient('VreadDeleted')
      delete("Patient/#{id}")
      assert_status([200, 204])
      get("Patient/#{id}/_history/#{vid1}")
      assert_status(200)
      deleted_vid = (Integer(vid1) + 1).to_s
      get("Patient/#{id}/_history/#{deleted_vid}")
      assert_status(410)
    end

    crud_test :cv_09_revive, 'Update after delete brings the resource back: 201, then a read answers 200',
              row: 'CRUD ○ (in scope); "A later PUT may bring a deleted resource back"',
              spec: 'or a 201 Created status code if the resource was created (or brought back to life/re-created)',
              url: "#{HTTP}#update" do
      id, = create_patient('Revived')
      delete("Patient/#{id}")
      assert_status([200, 204])
      put_resource("Patient/#{id}", patient_body('Revived2', id:))
      assert_status(201)
      get("Patient/#{id}")
      assert_status(200)
      assert json_body.dig('name', 0, 'family') == 'Revived2', 'the revived resource has other content'
    end

    crud_test :cv_10_batch, 'Batch: 200, a batch-response with one status per entry',
              row: 'Batch bundles ○ (in scope, REST layer)',
              spec: 'When processing the batch, the HTTP response code is 200 Ok if the batch was processed correctly, ' \
                    'regardless of the success of the operations within the Batch.',
              url: "#{HTTP}#transaction" do
      id = "batch-#{run_suffix}"
      bundle = {
        'resourceType' => 'Bundle', 'type' => 'batch',
        'entry' => [
          { 'resource' => patient_body('Batch', id:), 'request' => { 'method' => 'PUT', 'url' => "Patient/#{id}" } },
          { 'request' => { 'method' => 'GET', 'url' => "Patient/never-created-#{run_suffix}" } }
        ]
      }
      post('', body: JSON.generate(bundle), headers: fhir_json_headers)
      assert_status(200)
      body = json_body
      assert body['type'] == 'batch-response', "Bundle.type is #{body['type'].inspect}"
      statuses = Array(body['entry']).map { |e| e.dig('response', 'status').to_s[0, 3] }
      assert statuses == %w[201 404], "entry statuses #{statuses.inspect}, expected [\"201\", \"404\"]"
      get("Patient/#{id}")
      assert_status(200)
    end
  end
end
