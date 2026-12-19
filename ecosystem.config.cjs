const { existsSync } = require('node:fs')
const { join } = require('node:path')

const binary = process.platform === 'win32' ? 'rustfm.exe' : 'rustfm'
const bundled = existsSync(join(__dirname, binary))

module.exports = {
  apps: [{
    name: 'rustfm',
    cwd: __dirname,
    script: bundled ? `./${binary}` : `./target/release/${binary}`,
    interpreter: 'none',
    exec_mode: 'fork',
    instances: 1,
    autorestart: true,
    restart_delay: 5000,
    kill_timeout: 35000,
    max_memory_restart: '1G',
  }],
}
