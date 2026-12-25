CREATE TABLE `replays` (
	`scenario` text NOT NULL,
	`sequence` text NOT NULL,
	`result` text NOT NULL,
	`runs` integer DEFAULT 1 NOT NULL,
	`saved_at` integer NOT NULL,
	PRIMARY KEY(`scenario`, `sequence`),
	CONSTRAINT "known_scenario" CHECK("replays"."scenario" IN ('inventory','orders')),
	CONSTRAINT "valid_sequence" CHECK(length("replays"."sequence") BETWEEN 3 AND 8 AND "replays"."sequence" NOT GLOB '*[^1-4]*'),
	CONSTRAINT "positive_runs" CHECK("replays"."runs" > 0),
	CONSTRAINT "result_json" CHECK(json_valid("replays"."result"))
);
