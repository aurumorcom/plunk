export interface CreateAgentData {
  name: string;
  description?: string;
  url: string;
  headers?: Record<string, string>;
  timeoutSeconds?: number;
}

export type UpdateAgentData = Partial<CreateAgentData>;

export interface AgentResponse {
  id: string;
  name: string;
  description: string | null;
  type: 'WEBHOOK' | 'DIRECT';
  url: string;
  headers: null;
  headerStatus: 'NONE' | 'CONFIGURED' | 'REPLACEMENT_REQUIRED';
  timeoutSeconds: number;
  projectId: string;
  createdAt: Date;
  updatedAt: Date;
}

export interface AgentCallbackPayload {
  version: 1;
  success: boolean;
  type: 'completed' | 'failed' | 'cancelled';
  eventId: string;
  idempotencyKey: string;
  data?: {subject?: string; body?: string; metadata?: Record<string, unknown>};
  error?: string | null;
}
