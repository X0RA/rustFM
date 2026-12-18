module.exports = {
  apps: [{
    name: 'rustfm',
    cwd: __dirname,
    script: './target/release/rustfm',
    interpreter: 'none',
    exec_mode: 'fork',
    instances: 1,
    autorestart: true,
    restart_delay: 5000,
    kill_timeout: 35000,
    max_memory_restart: '1G',
  }],
}
