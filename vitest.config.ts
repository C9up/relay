import { configDefaults, defineConfig } from "vitest/config";

// The Redis fan-out suite needs a Redis server on REDIS_TEST_URL. In CI the
// file is always loaded and refuses to run without one. Elsewhere, with no
// URL, it is left out of the run and said so, rather than declared empty
// (Vitest fails a file with no suite) or reported as skipped.
const redisSuite = "tests/integration/redis-fan-out.test.ts";
const withoutRedis =
	process.env.REDIS_TEST_URL === undefined && process.env.CI === undefined;
if (withoutRedis) {
	console.warn(
		`[relay] REDIS_TEST_URL is not set: ${redisSuite} does not run. Start a Redis and set it to run the suite.`,
	);
}

export default defineConfig({
	test: {
		exclude: withoutRedis
			? [...configDefaults.exclude, redisSuite]
			: configDefaults.exclude,
		coverage: {
			provider: "v8",
			include: ["src/**"],
			// `src/vendor/**` is generated from scripts/vendor/ and identical in every
			// package that carries it, so measuring it here counts the same lines N
			// times and holds this package to a floor for code it cannot change. The
			// behaviour is pinned where it broke: bay's quasar-bridge suite covers the
			// two manager shapes the loader has to accept.
			exclude: ["src/**/*.d.ts", "src/vendor/**"],
			reporter: ["text-summary", "json-summary"],
			thresholds: {
				lines: 79,
				statements: 76,
				branches: 66,
				functions: 75,
			},
		},
	},
});
