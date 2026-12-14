import {createHmac} from 'node:crypto';
import {describe, expect, it, vi} from 'vitest';

vi.mock('../../app/constants.js', () => ({AGENTS_ENABLED: true, API_URI: 'https://api.example.com'}));
vi.mock('../../database/prisma.js', () => ({prisma: {}}));
vi.mock('../WorkflowExecutionService.js', () => ({WorkflowExecutionService: {}}));

import {AgentService} from '../AgentService.js';

const credential = 'test-callback-credential';
const body = Buffer.from('{"subject":"Olá"}\n');
const sign = (timestamp: string, bytes: Buffer) =>
  createHmac('sha256', credential).update(`${timestamp}.`).update(bytes).digest('hex');

describe('Agent callback proof', () => {
  it('accepts a signature for the exact request bytes', () => {
    const timestamp = String(Math.floor(Date.now() / 1000));
    expect(() => AgentService.verifyCallbackProof(credential, timestamp, `sha256=${sign(timestamp, body)}`, body)).not.toThrow();
  });

  it('rejects changed payload bytes and malformed hexadecimal signatures', () => {
    const timestamp = String(Math.floor(Date.now() / 1000));
    const signature = sign(timestamp, body);
    expect(() => AgentService.verifyCallbackProof(credential, timestamp, signature, Buffer.from(body.toString().trim()))).toThrow();
    expect(() => AgentService.verifyCallbackProof(credential, timestamp, `${signature}xyz`, body)).toThrow();
  });

  it('rejects signed timestamps outside the replay window', () => {
    const timestamp = String(Math.floor(Date.now() / 1000) - 600);
    expect(() => AgentService.verifyCallbackProof(credential, timestamp, sign(timestamp, body), body)).toThrow(/replay window/);
  });
});
