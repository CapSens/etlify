# frozen_string_literal: true

require "rails_helper"

# Custom job class for testing job_class option
class CustomSyncJob < ActiveJob::Base
  queue_as :custom_queue

  def perform(model_name, id, crm_name)
    # noop for testing
  end
end

RSpec.describe Etlify::StaleRecords::BatchSync do
  include AJTestAdapterHelpers

  before do
    aj_set_test_adapter!
    aj_clear_jobs
    # Clear cache between examples (keeps tests isolated)
    Etlify.config.cache_store.clear
  end

  let!(:company) { Company.create!(name: "CapSens", domain: "capsens.eu") }

  def create_user!(index:)
    User.create!(
      email: "user#{index}@example.com",
      full_name: "User #{index}",
      company: company
    )
  end

  describe ".call in async mode" do
    it "enqueues one BatchSyncJob per CRM with all record pairs" do
      allow(User).to receive(:etlify_crms).and_return(
        {
          hubspot: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
          salesforce: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
        }
      )

      user1 = create_user!(index: 1)
      user2 = create_user!(index: 2)

      stats = described_class.call(async: true, batch_size: 10)

      # 2 users x 2 CRMs = 4 syncs to perform
      expect(stats[:total]).to eq(4)
      expect(stats[:errors]).to eq(0)
      expect(stats[:per_model]["User"]).to eq(4)

      jobs = aj_enqueued_jobs
             .select { |j| j[:job] == Etlify::BatchSyncJob }
      expect(jobs.size).to eq(2)

      crm_names = jobs.map { |j| j[:args][0] }.sort
      expect(crm_names).to eq(["hubspot", "salesforce"])

      jobs.each do |job|
        flat_pairs = job[:args][1]
        pairs = flat_pairs.each_slice(2).to_a
        ids = pairs.map(&:last)
        expect(ids.sort).to eq([user1.id, user2.id].sort)
        pairs.each { |p| expect(p.first).to eq("User") }
      end
    end

    it "enqueues two BatchSyncJobs for one record linked to two CRMs" do
      allow(User).to receive(:etlify_crms).and_return(
        {
          hubspot: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
          salesforce: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
        }
      )

      user = create_user!(index: 1)

      stats = described_class.call(async: true, batch_size: 10)

      expect(stats[:total]).to eq(2)
      expect(stats[:errors]).to eq(0)
      expect(stats[:per_model]["User"]).to eq(2)

      jobs = aj_enqueued_jobs
             .select { |j| j[:job] == Etlify::BatchSyncJob }
      expect(jobs.size).to eq(2)

      crm_names = jobs.map { |j| j[:args][0] }.sort
      expect(crm_names).to eq(["hubspot", "salesforce"])

      jobs.each do |job|
        flat_pairs = job[:args][1]
        expect(flat_pairs).to eq(["User", user.id])
      end
    end

    it "filters by crm_name when provided" do
      allow(User).to receive(:etlify_crms).and_return(
        {
          hubspot: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
          salesforce: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
        }
      )

      user1 = create_user!(index: 1)
      user2 = create_user!(index: 2)

      stats = described_class.call(
        async: true,
        batch_size: 10,
        crm_name: :hubspot
      )

      expect(stats[:total]).to eq(2)
      expect(stats[:errors]).to eq(0)
      expect(stats[:per_model]["User"]).to eq(2)

      jobs = aj_enqueued_jobs
             .select { |j| j[:job] == Etlify::BatchSyncJob }
      expect(jobs.size).to eq(1)
      expect(jobs.first[:args][0]).to eq("hubspot")

      flat_pairs = jobs.first[:args][1]
      ids = flat_pairs.each_slice(2).map(&:last)
      expect(ids.sort).to eq([user1.id, user2.id].sort)
    end

    it "chunks records into multiple BatchSyncJobs respecting batch_size" do
      allow(User).to receive(:etlify_crms).and_return(
        {
          hubspot: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
        }
      )

      user1 = create_user!(index: 1)
      user2 = create_user!(index: 2)
      user3 = create_user!(index: 3)

      stats = described_class.call(async: true, batch_size: 2)

      expect(stats[:total]).to eq(3)
      expect(stats[:errors]).to eq(0)
      expect(stats[:per_model]["User"]).to eq(3)

      jobs = aj_enqueued_jobs
             .select { |j| j[:job] == Etlify::BatchSyncJob }
      expect(jobs.size).to eq(2)

      all_ids = jobs.flat_map { |job| job[:args][1].each_slice(2).map(&:last) }
      expect(all_ids.sort).to eq([user1.id, user2.id, user3.id].sort)

      chunk_sizes = jobs.map { |job| job[:args][1].each_slice(2).count }.sort
      expect(chunk_sizes).to eq([1, 2])
    end

    it "chunks each CRM's pairs independently" do
      allow(User).to receive(:etlify_crms).and_return(
        {
          hubspot: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
          salesforce: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
        }
      )

      create_user!(index: 1)
      create_user!(index: 2)
      create_user!(index: 3)

      described_class.call(async: true, batch_size: 2)

      jobs = aj_enqueued_jobs
             .select { |j| j[:job] == Etlify::BatchSyncJob }
      expect(jobs.size).to eq(4)

      jobs_per_crm = jobs.group_by { |j| j[:args][0] }
      chunk_sizes_per_crm = jobs_per_crm.transform_values do |crm_jobs|
        crm_jobs.map { |j| j[:args][1].each_slice(2).count }.sort
      end
      expect(chunk_sizes_per_crm).to eq(
        "hubspot" => [1, 2],
        "salesforce" => [1, 2]
      )
    end

    it "counts chunks dropped by the enqueue-time dedup lock",
       :aggregate_failures do
      allow(User).to receive(:etlify_crms).and_return(
        {
          hubspot: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
        }
      )

      user1 = create_user!(index: 1)
      user2 = create_user!(index: 2)
      user3 = create_user!(index: 3)

      # Pre-hold the lock of the first chunk (2 pairs) so its enqueue is
      # deduplicated; the second chunk (1 pair) goes through.
      held_pairs = ["User", user1.id, "User", user2.id]
      Etlify.config.cache_store.write(
        Etlify::BatchSyncJob.lock_key("hubspot", held_pairs),
        "1"
      )

      stats = described_class.call(async: true, batch_size: 2)

      expect(stats[:total]).to eq(3)
      expect(stats[:skipped_chunks]).to eq(1)

      jobs = aj_enqueued_jobs.select { |j| j[:job] == Etlify::BatchSyncJob }
      expect(jobs.size).to eq(1)
      expect(jobs.first[:args][1]).to eq(["User", user3.id])
    end

    it "returns zeros when there is nothing to sync" do
      allow(User).to receive(:etlify_crms).and_return({})

      stats = described_class.call(async: true, batch_size: 10)

      expect(stats[:total]).to eq(0)
      expect(stats[:errors]).to eq(0)
      expect(stats[:per_model]).to eq({})
      expect(aj_enqueued_jobs).to be_empty
    end
  end

  describe "batch_size validation" do
    it "raises ArgumentError on a non-positive batch_size",
       :aggregate_failures do
      expect do
        described_class.call(async: true, batch_size: 0)
      end.to raise_error(ArgumentError, "batch_size must be an integer >= 1")

      expect do
        described_class.call(async: true, batch_size: -5)
      end.to raise_error(ArgumentError, "batch_size must be an integer >= 1")
    end

    it "raises the same ArgumentError on a non-numeric batch_size",
       :aggregate_failures do
      expect do
        described_class.call(async: true, batch_size: nil)
      end.to raise_error(ArgumentError, "batch_size must be an integer >= 1")

      expect do
        described_class.call(async: true, batch_size: "abc")
      end.to raise_error(ArgumentError, "batch_size must be an integer >= 1")
    end
  end

  describe ".call in sync mode (inline)" do
    before do
      allow(User).to receive(:etlify_crms).and_return(
        {
          hubspot: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
        }
      )
    end

    it "invokes Synchronizer with the proper crm_name for each record" do
      user1 = create_user!(index: 1)
      user2 = create_user!(index: 2)

      synchronizer_calls = []
      allow(Etlify::Synchronizer).to receive(:call) do |record, crm_name:|
        synchronizer_calls << [record.class.name, record.id, crm_name]
      end

      stats = described_class.call(async: false, batch_size: 10)

      expect(stats[:total]).to eq(2)
      expect(stats[:errors]).to eq(0)
      expect(stats[:per_model]["User"]).to eq(2)

      expect(Etlify::Synchronizer).to have_received(:call).twice
      expect(synchronizer_calls).to match_array(
        [
          ["User", user1.id, :hubspot],
          ["User", user2.id, :hubspot],
        ]
      )
    end

    it "counts service errors but continues processing" do
      create_user!(index: 1)
      user2 = create_user!(index: 2)
      create_user!(index: 3)

      allow(Etlify::Synchronizer).to receive(:call) do |record, crm_name:|
        (record.id == user2.id) ? :error : :synced
      end

      stats = described_class.call(async: false, batch_size: 10)

      aggregate_failures do
        expect(stats[:total]).to eq(3)
        expect(stats[:errors]).to eq(1)
        expect(stats[:per_model]["User"]).to eq(3)
        expect(Etlify::Synchronizer).to have_received(:call)
          .exactly(3).times
      end
    end

    it "stops processing the CRM once the Synchronizer is rate limited", :aggregate_failures do
      create_user!(index: 1)
      create_user!(index: 2)
      create_user!(index: 3)

      expect(Etlify::Synchronizer).to receive(:call).once.and_return(:rate_limited)

      stats = described_class.call(async: false, batch_size: 10)

      expect(stats[:total]).to eq(0)
      expect(stats[:errors]).to eq(0)
    end

    it "restricts to the provided crm_name when passed" do
      allow(User).to receive(:etlify_crms).and_return(
        {
          hubspot: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
          salesforce: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
        }
      )

      create_user!(index: 1)
      create_user!(index: 2)

      called_crms = []
      allow(Etlify::Synchronizer).to receive(:call) do |_record, crm_name:|
        called_crms << crm_name
        true
      end

      stats = described_class.call(
        async: false,
        batch_size: 10,
        crm_name: :hubspot
      )

      expect(stats[:total]).to eq(2)
      expect(stats[:errors]).to eq(0)
      expect(stats[:per_model]["User"]).to eq(2)
      expect(called_crms).to all(eq(:hubspot))
    end
  end

  describe "custom job_class option" do
    before do
      Etlify::CRM.register(
        :custom_crm,
        adapter: Etlify::Adapters::NullAdapter.new,
        options: {job_class: "CustomSyncJob"}
      )
    end

    after do
      Etlify::CRM.registry.delete(:custom_crm)
    end

    it "uses the custom job_class when defined in CRM options" do
      allow(User).to receive(:etlify_crms).and_return(
        {
          custom_crm: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
        }
      )

      create_user!(index: 1)

      stats = described_class.call(async: true, batch_size: 10)

      expect(stats[:total]).to eq(1)
      jobs = aj_enqueued_jobs
      expect(jobs.size).to eq(1)
      expect(jobs.first[:job]).to eq(CustomSyncJob)
    end

    it "falls back to BatchSyncJob when no custom job_class" do
      Etlify::CRM.register(
        :default_job_crm,
        adapter: Etlify::Adapters::NullAdapter.new,
        options: {}
      )

      allow(User).to receive(:etlify_crms).and_return(
        {
          default_job_crm: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
        }
      )

      create_user!(index: 1)

      stats = described_class.call(async: true, batch_size: 10)

      expect(stats[:total]).to eq(1)
      jobs = aj_enqueued_jobs
      expect(jobs.size).to eq(1)
      expect(jobs.first[:job]).to eq(Etlify::BatchSyncJob)

      Etlify::CRM.registry.delete(:default_job_crm)
    end
  end

  describe "guard clause in sync mode" do
    it "skips records when guard returns false" do
      allow(User).to receive(:etlify_crms).and_return(
        {
          hubspot: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
            guard: ->(record) { record.email != "user2@example.com" },
          },
        }
      )

      create_user!(index: 1)
      create_user!(index: 2)
      create_user!(index: 3)

      synchronizer_calls = []
      allow(Etlify::Synchronizer).to receive(:call) do |record, crm_name:|
        synchronizer_calls << record.email
        :synced
      end

      stats = described_class.call(async: false, batch_size: 10)

      expect(stats[:total]).to eq(2)
      expect(stats[:errors]).to eq(0)
      expect(synchronizer_calls).to match_array(
        ["user1@example.com", "user3@example.com"]
      )
    end

    it "processes all records when guard returns true" do
      allow(User).to receive(:etlify_crms).and_return(
        {
          hubspot: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
            guard: ->(_record) { true },
          },
        }
      )

      create_user!(index: 1)
      create_user!(index: 2)

      allow(Etlify::Synchronizer).to receive(:call).and_return(:synced)

      stats = described_class.call(async: false, batch_size: 10)

      expect(stats[:total]).to eq(2)
      expect(Etlify::Synchronizer).to have_received(:call).twice
    end
  end

  describe "models: parameter" do
    it "restricts sync to the specified models" do
      crm_config = {
        hubspot: {
          adapter: Etlify::Adapters::NullAdapter.new,
          match_by: {property: :email, value: :email},
          crm_object_type: "contacts",
        },
      }

      allow(User).to receive(:etlify_crms).and_return(crm_config)
      allow(Company).to receive(:etlify_crms).and_return(crm_config)

      create_user!(index: 1)

      synchronizer_calls = []
      allow(Etlify::Synchronizer).to receive(:call) do |record, crm_name:|
        synchronizer_calls << record.class.name
        :synced
      end

      stats = described_class.call(
        models: [User],
        async: false,
        batch_size: 10
      )

      expect(stats[:total]).to eq(1)
      expect(stats[:per_model].keys).to eq(["User"])
      expect(synchronizer_calls).to eq(["User"])
    end
  end

  describe ".call in sync mode with multiple CRMs" do
    it "syncs each record for every configured CRM" do
      allow(User).to receive(:etlify_crms).and_return(
        {
          hubspot: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
          salesforce: {
            adapter: Etlify::Adapters::NullAdapter.new,
            match_by: {property: :email, value: :email},
            crm_object_type: "contacts",
          },
        }
      )

      create_user!(index: 1)
      create_user!(index: 2)

      called_crms = []
      allow(Etlify::Synchronizer).to receive(:call) do |_record, crm_name:|
        called_crms << crm_name
        :synced
      end

      stats = described_class.call(async: false, batch_size: 10)

      expect(stats[:total]).to eq(4)
      expect(stats[:errors]).to eq(0)
      expect(stats[:per_model]["User"]).to eq(4)
      expect(called_crms.count(:hubspot)).to eq(2)
      expect(called_crms.count(:salesforce)).to eq(2)
    end
  end

  describe "with a disabled CRM" do
    let(:crm_config) do
      {
        hubspot: {
          adapter: Etlify::Adapters::NullAdapter.new,
          match_by: {property: :email, value: :email},
          crm_object_type: "contacts",
        },
        salesforce: {
          adapter: Etlify::Adapters::NullAdapter.new,
          match_by: {property: :email, value: :email},
          crm_object_type: "contacts",
        },
      }
    end

    before do
      allow(User).to receive(:etlify_crms).and_return(crm_config)
      allow(Etlify::CRM).to receive(:enabled?).and_call_original
      allow(Etlify::CRM).to receive(:enabled?).with(:hubspot)
                                              .and_return(false)
    end

    it "skips the disabled CRM in async mode and still enqueues the others",
       :aggregate_failures do
      create_user!(index: 1)
      create_user!(index: 2)

      stats = described_class.call(async: true, batch_size: 10)

      expect(stats[:total]).to eq(2)
      expect(stats[:per_model]["User"]).to eq(2)

      jobs = aj_enqueued_jobs
             .select { |j| j[:job] == Etlify::BatchSyncJob }
      expect(jobs.size).to eq(1)
      expect(jobs.first[:args][0]).to eq("salesforce")
    end

    it "skips the disabled CRM in sync mode and still processes the others",
       :aggregate_failures do
      called_crms = []
      allow(Etlify::Synchronizer).to receive(:call) do |_record, crm_name:|
        called_crms << crm_name
        :synced
      end

      create_user!(index: 1)
      create_user!(index: 2)

      stats = described_class.call(async: false, batch_size: 10)

      expect(stats[:total]).to eq(2)
      expect(called_crms).to all(eq(:salesforce))
      expect(called_crms.size).to eq(2)
    end
  end

  describe "multiple models in async mode" do
    it "aggregates per_model counts across models and CRMs" do
      crm_config = {
        hubspot: {
          adapter: Etlify::Adapters::NullAdapter.new,
          match_by: {property: :email, value: :email},
          crm_object_type: "contacts",
        },
        salesforce: {
          adapter: Etlify::Adapters::NullAdapter.new,
          match_by: {property: :email, value: :email},
          crm_object_type: "contacts",
        },
      }

      allow(User).to receive(:etlify_crms).and_return(crm_config)
      allow(Company).to receive(:etlify_crms).and_return(crm_config)

      create_user!(index: 1) # company is already created by let!

      stats = described_class.call(async: true, batch_size: 10)

      # 2 models x 1 record x 2 CRMs = 4
      expect(stats[:total]).to eq(4)
      expect(stats[:errors]).to eq(0)
      expect(stats[:per_model]["User"]).to eq(2)
      expect(stats[:per_model]["Company"]).to eq(2)

      jobs = aj_enqueued_jobs
             .select { |j| j[:job] == Etlify::BatchSyncJob }
      # One BatchSyncJob per CRM (hubspot + salesforce)
      expect(jobs.size).to eq(2)

      crm_names = jobs.map { |j| j[:args][0] }.sort
      expect(crm_names).to eq(["hubspot", "salesforce"])
    end
  end

  describe "incremental: option" do
    it "runs a full pass when no previous pass is recorded" do
      expect(Etlify::StaleRecords::Finder).to receive(:call)
        .with(models: nil, crm_name: :hubspot, since: nil).and_call_original

      stats = described_class.call(crm_name: :hubspot, incremental: true)

      expect(stats[:since]).to be_nil
    end

    it "looks back from the start of the previous pass minus the overlap" do
      first_pass_at = Time.utc(2030, 1, 1, 12, 0)
      allow(Time).to receive(:current).and_return(first_pass_at)
      described_class.call(crm_name: :hubspot)
      expect(Etlify::StaleRecords::Finder).to receive(:call)
        .with(models: nil, crm_name: :hubspot, since: first_pass_at - described_class::INCREMENTAL_OVERLAP)
        .and_call_original

      stats = described_class.call(crm_name: :hubspot, incremental: true)

      expect(stats[:since]).to eq(first_pass_at - described_class::INCREMENTAL_OVERLAP)
    end

    it "keeps separate previous passes per CRM and models" do
      described_class.call(crm_name: :salesforce)
      expect(Etlify::StaleRecords::Finder).to receive(:call)
        .with(models: [User], crm_name: :hubspot, since: nil).and_call_original

      described_class.call(crm_name: :hubspot, models: [User], incremental: true)
    end

    it "does not record a pass cut short by a rate limit" do
      create_user!(index: 1)
      expect(Etlify::Synchronizer).to receive(:call).twice.and_return(:rate_limited)
      described_class.call(async: false, crm_name: :hubspot)
      expect(Etlify::StaleRecords::Finder).to receive(:call)
        .with(models: nil, crm_name: :hubspot, since: nil).and_call_original

      described_class.call(async: false, crm_name: :hubspot, incremental: true)
    end
  end
end
