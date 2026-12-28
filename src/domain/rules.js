// Turns the JSON rules of a tenant into plain functions. Operators, facts and jobs are fixed
// lists, so a rule can only ever describe data and can never run code.
import { SOURCES, STATUSES } from './schemas.js';

const OPERATORS = {
  eq: (expected) => (value) => value === expected,
  ne: (expected) => (value) => value !== expected,
  gt: (expected) => (value) => value > expected,
  gte: (expected) => (value) => value >= expected,
  lt: (expected) => (value) => value < expected,
  lte: (expected) => (value) => value <= expected,
  in: (expected) => {
    const values = new Set(expected);
    return (value) => values.has(value);
  },
};

const COMPARISONS = ['gt', 'gte', 'lt', 'lte'];

// The values each fact can have. A rule that names any other value would never match, and a paid
// customer would then get nothing, without an error.
const FACTS = {
  status: (value) => STATUSES.includes(value),
  source: (value) => SOURCES.includes(value),
  planId: (value) => typeof value === 'string' && value !== '',
  amountMinor: Number.isSafeInteger,
  currency: (value) => typeof value === 'string' && /^[A-Z]{3}$/.test(value),
};

const TEMPLATES = ['payment-failed', 'payment-pending'];
const ACTIONS = {
  'subscription.activate': ({ job }) => ({ job }),
  'email.send': ({ job, template }) => {
    if (!TEMPLATES.includes(template)) throw new Error(`unknown email template "${template}"`);
    return { job, template };
  },
};

function checkOperand(fact, name, expected) {
  if (COMPARISONS.includes(name) && fact !== 'amountMinor') throw new Error(`"${name}" works only with "amountMinor"`);
  if (name === 'in' && !(Array.isArray(expected) && expected.length > 0)) throw new Error('"in" needs a list with at least one value');
  for (const value of name === 'in' ? expected : [expected]) {
    if (!FACTS[fact](value)) throw new Error(`"${fact}" can never be ${JSON.stringify(value)}`);
  }
}

function compileCondition(fact, expected) {
  if (!Object.hasOwn(FACTS, fact)) throw new Error(`unknown fact "${fact}"`);
  const operators = expected !== null && typeof expected === 'object' ? expected : { eq: expected };
  const tests = Object.entries(operators).map(([name, value]) => {
    if (!Object.hasOwn(OPERATORS, name)) throw new Error(`unknown operator "${name}"`);
    checkOperand(fact, name, value);
    return OPERATORS[name](value);
  });
  if (tests.length === 0) throw new Error(`"${fact}" has no condition`);
  return (facts) => tests.every((test) => test(facts[fact]));
}

/** Returns facts => jobs. Every matching rule adds its jobs; the same job is added once. */
export function compileRules(rules) {
  const compiled = rules.map((rule, index) => {
    try {
      const conditions = Object.entries(rule.when).map(([fact, expected]) => compileCondition(fact, expected));
      if (conditions.length === 0) throw new Error('"when" is empty');
      const jobs = rule.then.map((action) => {
        if (!Object.hasOwn(ACTIONS, action.job)) throw new Error(`unknown job "${action.job}"`);
        return ACTIONS[action.job](action);
      });
      return { conditions, jobs };
    } catch (error) {
      throw new Error(`Rule ${index + 1} (${rule?.name ?? 'unnamed'}): ${error.message}`);
    }
  });

  return (facts) => {
    const jobs = new Map();
    for (const rule of compiled) {
      if (!rule.conditions.every((test) => test(facts))) continue;
      for (const job of rule.jobs) jobs.set(`${job.job}:${job.template ?? ''}`, job);
    }
    return [...jobs.values()];
  };
}

/**
 * What a new status may do to a payment. SUCCESS is final. A success after a failure means money
 * may have moved on a payment already reported as failed, so a person has to look at it.
 */
export function transition(current, next) {
  if (current === 'RECEIVED') return 'apply';
  if (current === 'PENDING') return next === 'PENDING' ? 'ignore' : 'apply';
  if (current === 'FAILED' && next === 'SUCCESS') return 'review';
  return 'ignore';
}
