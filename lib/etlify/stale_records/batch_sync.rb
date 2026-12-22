module Etlify
  module StaleRecords
    # BatchSync: enqueue or perform sync for all stale records discovered by
    # Finder. In async mode it enqueues one BatchSyncJob per CRM and per
    # batch_size slice of pairs; in sync mode it loads records and syncs
    # inline.
    class BatchSync
      DEFAULT_BATCH_SIZE = 1_000

      # An incremental pass looks this far back before the previous pass
      # started: a transaction committed after that start may carry an older
      # updated_at.
      INCREMENTAL_OVERLAP = 5.minutes

      # Public: Run a batch sync over all stale records.
      #
      # models:     Optional Array<Class> to restrict scanned models.
      # crm_name:   Optional Symbol/String; restrict processing to this CRM.
      # async:      true => enqueue jobs; false => perform inline.
      # batch_size: # of ids per batch.
      # incremental: true => only consider records that may have become stale
      #              since the previous pass over the same models and CRM
      #              (see Finder.call's since:). Without a previous pass, or
      #              with a cache store that keeps nothing, the pass is full.
      #              Run a full pass periodically: a record that was already
      #              stale and whose sync vanished without recording an error
      #              is only found again by a full pass.
      #
      # Returns a Hash with :total, :per_model, :errors and :since (nil for a
      # full pass).
      def self.call(
        models: nil,
        crm_name: nil,
        async: true,
        batch_size: DEFAULT_BATCH_SIZE,
        incremental: false
      )
        new(
          models: models,
          crm_name: crm_name,
          async: async,
          batch_size: batch_size,
          incremental: incremental
        ).call
      end

      def initialize(models:, crm_name:, async:, batch_size:, incremental: false)
        @models     = models
        @crm_name   = crm_name&.to_sym
        @async      = !!async
        @incremental = incremental
        @rate_limited = false
        @batch_size = Integer(batch_size, exception: false)
        if @batch_size.nil? || @batch_size < 1
          raise ArgumentError, "batch_size must be an integer >= 1"
        end
      end

      def call
        started_at = Time.current
        @since = previous_pass_started_at&.-(INCREMENTAL_OVERLAP) if @incremental

        stats = @async ? call_async : call_sync
        stats[:since] = @since

        # Records left over by a rate limited inline pass are stale since
        # before started_at: the next incremental pass must still see them.
        Etlify.config.cache_store.write(watermark_key, started_at) unless @rate_limited
        stats
      end

      private

      def call_async
        stats = {total: 0, per_model: {}, errors: 0, skipped_chunks: 0}
        pending_pairs = Hash.new { |h, k| h[k] = [] }

        stale_results.each do |model, per_crm|
          model_count = 0

          per_crm.each do |crm, relation|
            next unless Etlify::CRM.enabled?(crm)

            ids = relation.ids
            ids.each { |id| pending_pairs[crm] << [model.name, id] }
            model_count += ids.size
          end

          stats[:per_model][model.name] = model_count
          stats[:total] += model_count
        end

        stats[:skipped_chunks] = enqueue_batch_jobs(pending_pairs)
        stats
      end

      def call_sync
        stats = {total: 0, per_model: {}, errors: 0}

        stale_results.each do |model, per_crm|
          model_count  = 0
          model_errors = 0

          per_crm.each do |crm, relation|
            next unless Etlify::CRM.enabled?(crm)

            processed = process_model_sync(model, relation, crm_name: crm)
            model_count  += processed[:count]
            model_errors += processed[:errors]
          end

          stats[:per_model][model.name] = model_count
          stats[:total]  += model_count
          stats[:errors] += model_errors
        end

        stats
      end

      def stale_results
        Finder.call(models: @models, crm_name: @crm_name, since: @since)
      end

      def previous_pass_started_at
        Etlify.config.cache_store.read(watermark_key)
      end

      def watermark_key
        models_key = @models ? @models.map(&:name).sort.join(",") : "all"
        "etlify:stale_records:last_pass:#{@crm_name || 'all'}:#{models_key}"
      end

      # Process one model's stale relation inline (sync mode).
      def process_model_sync(model, relation, crm_name:)
        count  = 0
        errors = 0
        primary_key = model.primary_key.to_sym

        model.unscoped
             .where(primary_key => relation)
             .find_each(batch_size: @batch_size) do |record|
          conf  = record.class.etlify_crms.fetch(crm_name.to_sym)
          guard = conf[:guard]
          next if guard && !guard.call(record)

          service = Etlify::Synchronizer.call(record, crm_name: crm_name)
          # The quota holds for every remaining record: the next run picks them up.
          if service == :rate_limited
            @rate_limited = true
            break
          end

          count += 1
          errors += 1 if service == :error
        end

        {count: count, errors: errors}
      end

      # Enqueue one BatchSyncJob per CRM and per batch_size slice of pairs.
      # Splitting bounds the blast radius of a failure to a single chunk
      # instead of the full stale population.
      # Returns the number of chunks dropped by the job's enqueue-time
      # dedup lock (perform_later returns false when a callback aborts the
      # enqueue): stats[:total] counts what was discovered, not what was
      # actually enqueued.
      def enqueue_batch_jobs(pending_pairs)
        skipped = 0

        pending_pairs.each do |crm, pairs|
          job_class = job_class_for(crm)

          pairs.each_slice(@batch_size) do |chunk|
            enqueued = job_class.perform_later(crm.to_s, chunk.flatten)
            skipped += 1 if enqueued == false
          end
        end

        skipped
      end

      # Returns the job class to use for enqueuing batch sync jobs.
      # Uses the custom job_class from CRM options if defined,
      # otherwise falls back to Etlify::BatchSyncJob.
      def job_class_for(crm_name)
        crm_config = Etlify::CRM.registry[crm_name.to_sym]
        return Etlify::BatchSyncJob unless crm_config

        custom_class = crm_config.options[:job_class]
        return Etlify::BatchSyncJob unless custom_class

        custom_class.constantize
      end
    end
  end
end
