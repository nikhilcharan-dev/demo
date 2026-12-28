// Runs a load test while killing the workers and restarting every service.
// Usage: npm run crash-test -- --count=100000
import { spawn } from 'node:child_process';
import { setTimeout as sleep } from 'node:timers/promises';

const compose = (...args) => new Promise((resolve, reject) => {
  spawn('docker', ['compose', '--profile', 'app', '--profile', 'load', ...args], { stdio: ['ignore', 'ignore', 'inherit'] })
    .on('exit', (code) => (code === 0 ? resolve() : reject(new Error(`docker compose ${args.join(' ')} failed`))));
});
const started = Date.now();
const step = async (name, work) => {
  console.log(`[${((Date.now() - started) / 1000).toFixed(1)} s] ${name}`);
  await work();
};

const load = spawn('docker', ['compose', '--profile', 'app', '--profile', 'load', 'run', '--rm', '--no-deps', '-T', 'load', 'node', 'scripts/load.js', ...process.argv.slice(2)], { stdio: 'inherit' });
const finished = new Promise((resolve) => load.on('exit', resolve));

await sleep(2500);
await step('kill the workers without warning', () => compose('kill', '-s', 'SIGKILL', 'worker', 'mailer'));
await step('start the workers', () => compose('start', 'worker', 'mailer'));
// Early, while most requests are still being sent.
await step('kill the API without warning', () => compose('kill', '-s', 'SIGKILL', 'api'));
await step('start the API', () => compose('start', 'api'));
await sleep(2000);
await step('restart Kafka', () => compose('restart', 'kafka'));
await sleep(3000);
await step('restart RabbitMQ', () => compose('restart', 'rabbitmq'));
await sleep(3000);
await step('restart Postgres', () => compose('restart', 'postgres'));
await sleep(3000);
await step('kill the workers again', () => compose('kill', '-s', 'SIGKILL', 'worker', 'mailer'));
await step('start the workers', () => compose('start', 'worker', 'mailer'));
console.log(`[${((Date.now() - started) / 1000).toFixed(1)} s] all faults done, waiting for the load test`);
process.exitCode = await finished;
