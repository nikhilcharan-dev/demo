import { config } from '../src/shared/config.js';

/** The sample data and its published keys must never reach a real database. */
export function assertLocalDatabase() {
  const { host } = config.postgres;
  if (!['127.0.0.1', 'localhost', 'postgres'].includes(host)) {
    throw new Error(`Refusing to run against "${host}": this script is for the local containers only`);
  }
}
