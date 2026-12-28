-- Remove only the two known QA tables, then the now-empty QA schema.
-- RESTRICT prevents deletion of unrelated dependent objects.
DROP TABLE IF EXISTS ${qa_schema}.orders, ${qa_schema}.loaded_files RESTRICT;
DROP SCHEMA IF EXISTS ${qa_schema} RESTRICT;
