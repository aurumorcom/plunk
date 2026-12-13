import {afterEach, describe, expect, it, vi} from 'vitest';
import {factories, getPrismaClient} from '../../../../../test/helpers';

vi.mock('undici', async importOriginal => ({
  ...(await importOriginal<typeof import('undici')>()),
  fetch: vi.fn(),
}));

const {fetch} = await import('undici');
const {WorkflowExecutionService} = await import('../WorkflowExecutionService.js');
const {AgentService} = await import('../AgentService.js');

/**
 * safeFetch follows redirects by hand. Each redirect's body has to be released,
 * or its socket stays tied up on the shared keep-alive agent until GC.
 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
const service = WorkflowExecutionService as any;
const safeFetch = (url: string) => service.safeFetch(url, {method: 'GET'});

const redirectWithBody = (location: string | null, onCancel: () => void) =>
  new Response(
    new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('<html>Moved</html>'));
      },
      cancel: onCancel,
    }),
    {status: 301, headers: location ? {location} : {}},
  );

describe('WorkflowExecutionService webhook redirects', () => {
  afterEach(() => {
    vi.mocked(fetch).mockReset();
  });

  it('releases the body of every redirect it follows', async () => {
    const cancelled = vi.fn();
    vi.mocked(fetch)
      .mockResolvedValueOnce(redirectWithBody('https://example.com/final', cancelled) as never)
      .mockResolvedValueOnce(new Response('OK', {status: 200}) as never);

    const response = await safeFetch('http://example.com/start');

    expect(await response.text()).toBe('OK');
    expect(cancelled).toHaveBeenCalledTimes(1);
    expect(vi.mocked(fetch).mock.calls[1]![0]).toBe('https://example.com/final');
  });

  it('rejects an Agent redirect without forwarding its credentials and releases the response', async () => {
    const cancelled = vi.fn();
    vi.mocked(fetch).mockResolvedValueOnce(redirectWithBody('https://other.fixture.test/', cancelled) as never);
    vi.stubEnv('AGENT_HEADER_ENCRYPTION_KEY', 'ab'.repeat(32));
    try {
      const {project} = await factories.createUserWithProject();
      const {id} = await AgentService.create(project.id, {name: 'Redirect fixture', url: 'https://agent.fixture.test/invoke',
        headers: {Authorization: 'synthetic-redirect-credential'}});
      const endpoint = await getPrismaClient().agent.findUniqueOrThrow({where: {id}});
      await expect(AgentService.postInvocation(endpoint, {
        idempotencyKey: 'fixture-invocation', token: 'fixture-token', timeoutMs: 1000, context: {}, metadata: {},
      })).resolves.toBe('REJECTED');
      expect(fetch).toHaveBeenCalledOnce();
      expect(vi.mocked(fetch).mock.calls[0]?.[1]?.headers).toMatchObject({Authorization: 'synthetic-redirect-credential'});
      expect(cancelled).toHaveBeenCalledOnce();
    } finally {
      vi.unstubAllEnvs();
    }
  });

  it('blocks insecure and private Agent endpoints before opening a connection', async () => {
    await expect(WorkflowExecutionService.safeExternalFetch('http://agent.fixture.test/', {method: 'POST'})).rejects.toThrow('HTTPS');
    await expect(WorkflowExecutionService.safeExternalFetch('https://127.0.0.1/', {method: 'POST'})).rejects.toThrow('private/internal');
    expect(fetch).not.toHaveBeenCalled();
  });

  it('releases the body of a redirect with no Location header', async () => {
    const cancelled = vi.fn();
    vi.mocked(fetch).mockResolvedValueOnce(redirectWithBody(null, cancelled) as never);

    await expect(safeFetch('http://example.com/start')).rejects.toThrow('Redirect with no Location header');
    expect(cancelled).toHaveBeenCalledTimes(1);
  });
});
