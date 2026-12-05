module github.com/threads3/threads3/integrations/store/postgres

go 1.26.0

require (
	github.com/jackc/pgx/v5 v5.9.2
	github.com/threads3/threads3 v0.4.0
)

require (
	github.com/gorilla/websocket v1.5.3 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	github.com/robfig/cron/v3 v3.0.1 // indirect
	github.com/santhosh-tekuri/jsonschema/v6 v6.0.2 // indirect
	golang.org/x/sync v0.22.0 // indirect
	golang.org/x/text v0.41.0 // indirect
)

// Local development builds against this checkout; consumers of the module
// get the required release above (replace directives only apply here).
replace github.com/threads3/threads3 => ../../..
