module Etlify
  module StaleRecords
    # Finder builds, for each configured model/CRM, an ids-only relation
    # containing records that are considered "stale" and need to be synced.
    #
    # Return shape:
    #   {
    #     User    => { hubspot: <ActiveRecord::Relation> },
    #     Company => { hubspot: <ActiveRecord::Relation> }
    #   }
    #
    # Each returned relation:
    #   - selects only a single column "id"
    #   - is safe to `pluck(:id)` (no ambiguous columns)
    #   - is ordered ASC by id (stable batching)
    class Finder
      class << self
        # Public: Build a nested Hash of:
        #   { ModelClass => { crm_sym => ActiveRecord::Relation(ids only) } }
        #
        # models   - Optional Array of model classes to restrict the search.
        # crm_name - Optional Symbol/String to target a single CRM.
        # since    - Optional Time. When given, only records that may have
        #            become stale after it are considered (see
        #            candidate_ids_sql); a record that was already stale
        #            before it and is not retried is missed.
        #
        # Returns a Hash.
        def call(models: nil, crm_name: nil, since: nil)
          targets = models || etlified_models(crm_name: crm_name)

          targets.each_with_object({}) do |model, out|
            next unless model.table_exists?

            crms = configured_crm_names_for(model, crm_name: crm_name)
            next if crms.empty?

            out[model] = crms.each_with_object({}) do |crm, per_crm|
              per_crm[crm] = stale_relation_for(model, crm_name: crm, since: since)
            end
          end
        end

        private

        # ---------- Model discovery / filtering ----------

        def etlified_models(crm_name: nil)
          models = ActiveRecord::Base.descendants.select do |m|
            next false unless m.respond_to?(:table_exists?) && m.table_exists?
            next false unless m.respond_to?(:etlify_crms) && m.etlify_crms.present?

            if crm_name
              m.etlify_crms.key?(crm_name.to_sym)
            else
              m.etlify_crms.any?
            end
          end

          # Skip STI subclasses that only inherited etlify_crms via
          # class_attribute from their base class (they don't have their
          # own config). The base class already covers those records.
          models.reject do |m|
            m.superclass.in?(models) && m.table_name == m.superclass.table_name
          end
        end

        def configured_crm_names_for(model, crm_name: nil)
          return [] unless model.respond_to?(:etlify_crms) && model.etlify_crms

          if crm_name && model.etlify_crms.key?(crm_name.to_sym)
            [crm_name.to_sym]
          else
            model.etlify_crms.keys
          end
        end

        # ---------- Core relation builder (Arel-based) ----------

        # Alias of the joined crm_synchronisations row. A dependency chain may
        # itself go through crm_synchronisations: under the bare table name its
        # subquery would read its own row instead of the owner's last_synced_at.
        SYNC_ALIAS = "etlify_owner_sync".freeze

        # Build the "stale" ids-only relation for one model/CRM.
        #
        # Strategy:
        #   - LEFT OUTER JOIN crm_synchronisations scoped to given CRM.
        #   - WHERE sync.id IS NULL
        #       OR owner.updated_at > last_synced_at
        #       OR EXISTS (dependency row updated after last_synced_at)
        #       OR ...
        #   - SELECT "<owners>.<pk> AS id"
        #   - Wrap in a subquery aliased as "<owners>", ordered ASC by id,
        #     then restrict it to stale_scope when configured.
        #
        # Each dependency is an EXISTS probe: a synced owner only costs the
        # conditions evaluated until one holds, each one an index range scan
        # on (foreign key, updated_at) where the application provides it,
        # instead of a MAX over all its children for every dependency.
        #
        # The ORDER BY keeps the subquery from being flattened, so staleness
        # is decided before stale_scope runs. When few records are stale, an
        # expensive scope is then evaluated against a handful of ids, if at
        # all, instead of against the whole table.
        def stale_relation_for(model, crm_name:, since: nil)
          conn       = model.connection
          owner_tbl  = model.table_name
          owner_arel = arel_table(model)
          sync_arel  = CrmSynchronisation.arel_table.alias(SYNC_ALIAS)

          # For STI subclasses, use the base class to build queries so Rails
          # does not inject WHERE type = '...' on the subquery alias (which
          # only exposes the id column). The STI filter is added manually to
          # the inner query where the real table columns are accessible.
          query_class = sti_subclass?(model) ? model.base_class : model

          join_on =
            sync_arel[:resource_type]
            .eq(model.name)
            .and(sync_arel[:resource_id].eq(owner_arel[model.primary_key]))
            .and(sync_arel[:crm_name].eq(crm_name.to_s))

          join_sql = owner_arel.create_join(
            sync_arel, owner_arel.create_on(join_on), Arel::Nodes::OuterJoin
          )

          last_synced_sql =
            "COALESCE(#{q_alias(conn, SYNC_ALIAS)}.#{qc(conn, 'last_synced_at')}, #{epoch_literal(conn)})"
          changed_sql = changed_since_last_sync_sql(
            model,
            crm_name: crm_name,
            conn: conn,
            last_synced_sql: last_synced_sql
          )
          where_pred = sync_arel[:id].eq(nil).or(Arel::Nodes::Grouping.new(Arel.sql(changed_sql)))

          # Exclude records that have exhausted their retry budget.
          max_errors = max_sync_errors_for(crm_name)
          below_error_limit = sync_arel[:id].eq(nil).or(
            Arel::Nodes::NamedFunction.new(
              "COALESCE", [sync_arel[:error_count], Arel.sql("0")]
            ).lt(max_errors)
          )
          where_pred = where_pred.and(below_error_limit)

          qualified_pk_sql =
            "#{conn.quote_table_name(owner_tbl)}." \
            "#{conn.quote_column_name(model.primary_key)}"

          inner_rel =
            query_class
            .unscoped
            .from(owner_arel)
            .joins(join_sql)
            .where(where_pred)
            .select(Arel.sql("#{qualified_pk_sql} AS id"))
            .reorder(Arel.sql("#{qualified_pk_sql} ASC"))

          # Add STI type filter on the inner query where the real table is
          # accessible, rather than letting Rails add it on the outer query.
          if sti_subclass?(model)
            inner_rel = inner_rel.where(
              owner_arel[model.inheritance_column].eq(model.sti_name)
            )
          end

          candidate_ids = nil
          if since
            candidate_ids_sql = candidate_ids_sql(
              model,
              crm_name: crm_name,
              conn: conn,
              since: since,
              qualified_pk_sql: qualified_pk_sql
            )
            # Read now rather than nested: given the exact ids, the planner
            # checks staleness per candidate instead of guessing their number.
            candidate_ids = conn.select_values(candidate_ids_sql)
            inner_rel = inner_rel.where(owner_arel[model.primary_key].in(candidate_ids))
          end

          sub_sql   = inner_rel.to_sql

          # Key point: alias the subquery as the real table name so AR's pluck(:id)
          # which emits `"#{owner_tbl}"."id"` remains valid.
          tbl_alias = conn.quote_table_name(owner_tbl)
          sub_from  = Arel.sql("(#{sub_sql}) AS #{tbl_alias}")

          # Keep a single id column and stable order.
          outer =
            query_class
            .unscoped
            .from(sub_from)
            .select("id")
            .reorder("id ASC")

          # Apply stale_scope if configured to restrict which records the Finder
          # considers. This avoids scanning records that sync_if would skip anyway,
          # preventing unnecessary CrmSynchronisation rows from being created.
          stale_scope = model.etlify_crms.dig(crm_name, :stale_scope)
          if stale_scope
            scoped_ids = model.instance_exec(&stale_scope).select(model.primary_key)
            # Restricted to the candidates inside the scope's own subquery: the
            # planner does not push the candidates of the outer query into it,
            # and would evaluate the scope over the whole table.
            scoped_ids = scoped_ids.where(model.primary_key => candidate_ids) if candidate_ids
            outer.where(id: scoped_ids)
          else
            outer
          end
        end

        # ---------- Incremental candidates ----------

        # SQL selecting the ids of the records that may have become stale after
        # `since`:
        #   - never synced, or synced without a last_synced_at;
        #   - in error, so that failed syncs keep being retried;
        #   - changed after `since`, themselves or through a dependency.
        #
        # Each branch is driven from the rows that qualify in its own table:
        # its cost follows the number of changes when that table has an index
        # on its timestamp column, and is one scan of the table otherwise.
        def candidate_ids_sql(model, crm_name:, conn:, since:, qualified_pk_sql:)
          owner_qt = qt(conn, model.table_name)
          since_sql = conn.quote(since)
          sync_qt = qt(conn, CrmSynchronisation.table_name)
          sync_of_model_sql =
            "#{sync_qt}.#{qc(conn, 'resource_type')} = #{conn.quote(model.name)} " \
            "AND #{sync_qt}.#{qc(conn, 'crm_name')} = #{conn.quote(crm_name.to_s)}"

          branches = [
            <<-SQL.squish,
              SELECT #{qualified_pk_sql} FROM #{owner_qt}
              WHERE NOT EXISTS (
                SELECT 1 FROM #{sync_qt}
                WHERE #{sync_of_model_sql} AND #{sync_qt}.#{qc(conn, 'resource_id')} = #{qualified_pk_sql}
              )
            SQL
            <<-SQL.squish,
              SELECT #{sync_qt}.#{qc(conn, 'resource_id')} FROM #{sync_qt}
              WHERE #{sync_of_model_sql}
                AND (#{sync_qt}.#{qc(conn, 'last_synced_at')} IS NULL OR #{sync_qt}.#{qc(conn, 'error_count')} > 0)
            SQL
          ]

          owner_ts_col = timestamp_column_for_model(model)
          if owner_ts_col
            branches <<
              "SELECT #{qualified_pk_sql} FROM #{owner_qt} WHERE #{owner_qt}.#{qc(conn, owner_ts_col)} > #{since_sql}"
          end

          deps = Array(model.etlify_crms.dig(crm_name.to_sym, :dependencies)).map(&:to_sym)
          deps.each do |dep_name|
            reflection = model.reflect_on_association(dep_name)
            next unless reflection

            condition = dependency_changed_sql(model, reflection, conn, since_sql)
            branches << "SELECT #{qualified_pk_sql} FROM #{owner_qt} WHERE #{condition}" if condition
          end

          branches.join(" UNION ")
        end

        # ---------- Max sync errors resolution ----------

        def max_sync_errors_for(crm_name)
          registry_item = Etlify::CRM.registry[crm_name.to_sym]
          if registry_item
            registry_item.options.fetch(
              :max_sync_errors, Etlify.config.max_sync_errors
            )
          else
            Etlify.config.max_sync_errors
          end
        end

        # ---------- Change detection (owner + dependencies) ----------

        # SQL condition true when the owner or one of its configured
        # dependencies changed after last_synced_sql. A NULL timestamp never
        # counts as a change. Returns a condition that never holds when
        # nothing can change.
        def changed_since_last_sync_sql(model, crm_name:, conn:, last_synced_sql:)
          conditions = []

          owner_ts_col = timestamp_column_for_model(model)
          if owner_ts_col
            conditions << "#{qt(conn, model.table_name)}.#{qc(conn, owner_ts_col)} > #{last_synced_sql}"
          end

          deps =
            Array(
              model.etlify_crms.dig(crm_name.to_sym, :dependencies)
            ).map(&:to_sym)

          deps.each do |dep_name|
            reflection = model.reflect_on_association(dep_name)
            next unless reflection

            condition = dependency_changed_sql(model, reflection, conn, last_synced_sql)
            conditions << condition if condition
          end

          return "1 = 0" if conditions.empty?

          conditions.map { |condition| "(#{condition})" }.join(" OR ")
        end

        # Choose dependency strategy. Returns nil when the dependency cannot
        # be watched.
        def dependency_changed_sql(model, reflection, conn, last_synced_sql)
          # Polymorphic belongs_to: do not scan the table for type discovery.
          return nil if reflection.polymorphic? && reflection.macro == :belongs_to

          if reflection.through_reflection
            return through_dependency_changed_sql(model, reflection, conn, last_synced_sql)
          end

          if reflection.macro == :has_and_belongs_to_many
            return habtm_dependency_changed_sql(model, reflection, conn, last_synced_sql)
          end

          direct_dependency_changed_sql(model, reflection, conn, last_synced_sql)
        end

        # ---------- Direct associations (belongs_to / has_one / has_many) ---

        def direct_dependency_changed_sql(model, reflection, conn, last_synced_sql)
          owner_arel = arel_table(model)
          ts_col = dep_timestamp_column(reflection.klass)
          return nil unless ts_col

          dep_arel = reflection.klass.arel_table

          # The dispatcher routes polymorphic belongs_to, :through and HABTM
          # away, so only belongs_to, has_one and has_many reach this point.
          preds =
            if reflection.macro == :belongs_to
              # Respect custom primary_key on the target.
              dep_pk =
                reflection.options[:primary_key] ||
                reflection.klass.primary_key

              [dep_arel[dep_pk].eq(owner_arel[reflection.foreign_key])]
            else
              owner_preds = [
                dep_arel[reflection.foreign_key]
                  .eq(owner_arel[model.primary_key]),
              ]

              # Respect polymorphic :as on the dependency if present.
              if (poly_as = reflection.options[:as])
                owner_preds << dep_arel["#{poly_as}_type"].eq(model.name)
              end

              owner_preds
            end
          preds << dep_arel[ts_col].gt(Arel.sql(last_synced_sql))

          sub =
            dep_arel
            .project(Arel.sql("1"))
            .where(preds.reduce(&:and))

          "EXISTS (#{sub.to_sql})"
        end

        # ----------------------------- HABTM -------------------------------

        # A source row reached through the join table changed after the last
        # sync. Respect custom foreign keys when available.
        def habtm_dependency_changed_sql(model, reflection, conn, last_synced_sql)
          owner_tbl  = model.table_name
          source_tbl = reflection.klass.table_name
          ts_col     = dep_timestamp_column(reflection.klass)
          return nil unless ts_col

          source_pk  =
            reflection.options[:association_primary_key] ||
            reflection.klass.primary_key

          source_qt  = conn.quote_table_name(source_tbl)
          source_tc  = conn.quote_column_name(ts_col)

          join_tbl   = reflection.join_table.to_s
          jt_qt      = conn.quote_table_name(join_tbl)

          owner_fk   = reflection.foreign_key.to_s
          source_fk  = reflection.association_foreign_key.to_s

          <<-SQL.squish
            EXISTS (
              SELECT 1
              FROM #{jt_qt}
              INNER JOIN #{source_qt}
                ON #{source_qt}.#{conn.quote_column_name(source_pk)} =
                   #{jt_qt}.#{conn.quote_column_name(source_fk)}
              WHERE #{jt_qt}.#{conn.quote_column_name(owner_fk)} =
                    #{conn.quote_table_name(owner_tbl)}.#{conn.quote_column_name(model.primary_key)}
                AND #{source_qt}.#{source_tc} > #{last_synced_sql}
            )
          SQL
        end

        # Simplified handler for complex has_many :through :through cases
        # Uses ActiveRecord's own join building to handle nested :through associations
        def through_via_activerecord_sql(model, reflection, ts_col, conn, last_synced_sql)
          owner_tbl = model.table_name
          target_tbl = reflection.klass.table_name

          # Build a sample query using ActiveRecord to get the join structure
          # We'll use to_sql to get the full SQL with joins
          sample_relation = model.unscoped.joins(reflection.name).where("1=0")
          full_sql = sample_relation.to_sql

          # Extract the JOIN clauses from the full SQL
          # Pattern: FROM "table" INNER JOIN ... WHERE
          if full_sql =~ /FROM "#{owner_tbl}"(.+?)WHERE/m
            joins_sql = $1.strip
          else
            # Unparseable joins: the dependency is not watched.
            return nil
          end

          # The chain's target is the last occurrence of its table. Rails
          # aliases repeated tables, and it is often an earlier hop that gets
          # the alias while the target itself stays bare.
          target_alias = target_tbl
          joins_sql.scan(/"#{Regexp.escape(target_tbl)}"(?:\s+(?:AS\s+)?"([^"]+)")?/) do |match|
            target_alias = match[0] || target_tbl
          end

          # Create an alias for the owner table in the subquery to avoid conflicts
          # The outer query references "users"."id", so we need to use a different reference
          owner_alias = "#{owner_tbl}_outer"
          owner_table_quoted = conn.quote_table_name(owner_tbl)
          owner_alias_quoted = conn.quote_table_name(owner_alias)
          target_table_quoted = conn.quote_table_name(target_alias)

          # Replace the first occurrence of the owner table in FROM with an aliased version
          # FROM "users" becomes FROM "users" AS "users_outer"
          joins_with_alias = joins_sql.sub(
            /\A(\s*)INNER JOIN "#{Regexp.escape(owner_tbl)}"/,
            "\\1INNER JOIN #{owner_table_quoted} AS #{owner_alias_quoted}"
          )

          # Replace all references to the owner table in the joins to use the alias
          joins_with_alias.gsub!(/"#{Regexp.escape(owner_tbl)}"\./, "#{owner_alias_quoted}.")

          <<-SQL.squish
            EXISTS (
              SELECT 1
              FROM #{owner_table_quoted} AS #{owner_alias_quoted}
              #{joins_with_alias}
              WHERE #{owner_alias_quoted}.#{conn.quote_column_name(model.primary_key)} =
                    #{owner_table_quoted}.#{conn.quote_column_name(model.primary_key)}
                AND #{target_table_quoted}.#{conn.quote_column_name(ts_col)} > #{last_synced_sql}
            )
          SQL
        end

        # -------------------------- has_* :through -------------------------
        # A source row reached via the through table changed after the last sync.
        # Handles nested :through and self-joins by aliasing source/join tables.
        def through_dependency_changed_sql(model, reflection, conn, last_synced_sql)
          through    = reflection.through_reflection
          source     = reflection.source_reflection
          ts_col     = dep_timestamp_column(reflection.klass)
          return nil unless ts_col

          # Chains with more than one intermediate table need more joins than
          # this method emits: let ActiveRecord build them.
          if through.through_reflection || source.try(:through_reflection)
            return through_via_activerecord_sql(model, reflection, ts_col, conn, last_synced_sql)
          end

          owner_tbl   = model.table_name
          through_tbl = through.klass.table_name
          source_tbl  = reflection.klass.table_name

          # Always alias the source table to avoid duplicate-name errors when it is
          # the same class/table as the owner (self-joins over :through).
          src_alias   = "#{source_tbl}_src"

          # Correlated predicate owner -> through
          owner_fk = through.foreign_key
          if through.macro == :belongs_to
            # belongs_to :through — FK is on the owner table (ex: trading_operations.buyer_id = trading_positions.id)
            owner_to_through_preds = [
              "#{qt(conn, owner_tbl)}.#{qc(conn, owner_fk)} = " \
              "#{qt(conn, through_tbl)}.#{qc(conn, through.klass.primary_key)}",
            ]
          else
            # has_many/has_one :through — FK is on the through table (ex: users_profiles.user_id = users.id)
            owner_to_through_preds = [
              "#{qt(conn, through_tbl)}.#{qc(conn, owner_fk)} = " \
              "#{qt(conn, owner_tbl)}.#{qc(conn, model.primary_key)}",
            ]
          end
          if (as = through.options[:as])
            owner_to_through_preds << "#{qt(conn, through_tbl)}." \
                                      "#{qc(conn, "#{as}_type")} = #{conn.quote(model.name)}"
          end

          through_pk =
            through.options[:primary_key] || through.klass.primary_key

          if source.macro == :belongs_to
            src_pk = source.options[:primary_key] || reflection.klass.primary_key
            src_fk = source.foreign_key
            join_preds = [
              "#{q_alias(conn, src_alias)}.#{qc(conn, src_pk)} = " \
              "#{qt(conn, through_tbl)}.#{qc(conn, src_fk)}",
            ]
            # Polymorphic source type filter (e.g. owner_type = 'Users::Profile')
            if source.options[:polymorphic] && reflection.options[:source_type]
              join_preds << "#{qt(conn, through_tbl)}." \
                            "#{qc(conn, "#{source.name}_type")} = " \
                            "#{conn.quote(reflection.options[:source_type])}"
            end
            join_on = join_preds.map { |p| "(#{p})" }.join(" AND ")
          else
            join_on =
              "#{q_alias(conn, src_alias)}.#{qc(conn, source.foreign_key)} = " \
              "#{qt(conn, through_tbl)}.#{qc(conn, through_pk)}"

            # The polymorphic column sits on the source table and stores the
            # through model's name, not the owner's.
            if (as = source.options[:as])
              join_on +=
                " AND #{q_alias(conn, src_alias)}." \
                "#{qc(conn, "#{as}_type")} = " \
                "#{conn.quote(through.klass.polymorphic_name)}"
            end
          end

          where_preds = owner_to_through_preds + [
            "#{q_alias(conn, src_alias)}.#{qc(conn, ts_col)} > #{last_synced_sql}",
          ]

          <<-SQL.squish
            EXISTS (
              SELECT 1
              FROM #{qt(conn, through_tbl)}
              INNER JOIN #{aliased_table(conn, source_tbl, src_alias)}
                ON #{join_on}
              WHERE #{where_preds.map { |p| "(#{p})" }.join(' AND ')}
            )
          SQL
        end

        # ----------------------------- Helpers -----------------------------

        # True when the model is an STI subclass (shares table with its parent).
        def sti_subclass?(model)
          model.base_class != model
        end

        def qt(conn, table_name)
          conn.quote_table_name(table_name)
        end

        def qc(conn, col_name)
          conn.quote_column_name(col_name)
        end

        def q_alias(conn, alias_name)
          # Quote SQL identifier used as an alias
          conn.quote_table_name(alias_name)
        end

        def aliased_table(conn, table_name, alias_name)
          "#{qt(conn, table_name)} AS #{q_alias(conn, alias_name)}"
        end

        # Pick a timestamp column for a given ActiveRecord class.
        # Prefer "updated_at", fallback to "created_at", else nil.
        def dep_timestamp_column(klass)
          cols = klass.column_names
          return "updated_at" if cols.include?("updated_at")
          return "created_at" if cols.include?("created_at")

          nil
        end

        def timestamp_column_for_model(model)
          dep_timestamp_column(model)
        end

        # String literal of the epoch for raw SQL fragments.
        def epoch_literal(conn)
          adapter = conn.adapter_name.to_s.downcase
          if adapter.include?("postgres")
            "TIMESTAMP '1970-01-01 00:00:00'"
          else
            "DATETIME('1970-01-01 00:00:00')"
          end
        end

        # Unscoped arel_table helper.
        def arel_table(model)
          model.unscoped.arel_table
        end
      end
    end
  end
end
