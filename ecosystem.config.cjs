// pm2 config:  pm2 start ecosystem.config.cjs
//
// The app loads .env itself (see src/env.js), so no --env-file is needed here.
// To run simulated under pm2, set DRY_RUN in the env block below - pm2's env
// wins over .env.
module.exports = {
  apps: [
    {
      name: "copy",
      script: "dist/src/index.js",
      cwd: __dirname,          // keeps logs/ and .env resolution anchored here
      exec_mode: "fork",
      instances: 1,
      autorestart: true,
      max_restarts: 10,
      restart_delay: 5000,
      min_uptime: "30s",       // a crash inside 30s counts as a failed start
      time: true,              // timestamp pm2 log lines
      merge_logs: true,
      kill_timeout: 5000,      // let the SIGINT handler flush the book
      env: {
        NODE_ENV: "production",
        // DRY_RUN: "true",
      },
    },
  ],
};
