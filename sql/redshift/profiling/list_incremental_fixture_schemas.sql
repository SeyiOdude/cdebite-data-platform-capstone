-- Read-only: inspect any remaining live fixture schemas. No automatic deletion.
SELECT nspname AS fixture_schema
FROM pg_namespace
WHERE LEFT(nspname,LENGTH('cdebite_inc_fixture_'))='cdebite_inc_fixture_'
ORDER BY nspname;
