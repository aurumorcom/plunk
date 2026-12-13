export interface CreateEmailAccountData {
  from: string;
  fromName?: string;
  replyTo?: string;
  userId: string;
  domainId: string;
  dailyLimit?: number;
  smtp?: {host: string; port: number; security: 'TLS' | 'STARTTLS'; username: string; authMethod: 'PASSWORD'};
  imap?: {host: string; port: number; security: 'TLS' | 'STARTTLS'; username: string; authMethod: 'PASSWORD'; folders?: string[]};
  smtpPassword?: string;
  imapPassword?: string;
}

export interface UpdateEmailAccountData {
  fromName?: string | null;
  replyTo?: string | null;
  dailyLimit?: number | null;
  status?: 'ACTIVE' | 'PAUSED' | 'REQUIRES_SETUP';
  inboundEnabled?: boolean;
  smtp?: CreateEmailAccountData['smtp'];
  imap?: CreateEmailAccountData['imap'];
  /** Omit to retain unless the connection config changes; null revokes. */
  smtpPassword?: string | null;
  /** Omit to retain unless the connection config changes; null revokes. */
  imapPassword?: string | null;
}

export interface ProbeEmailAccountData {
  protocol: 'smtp' | 'imap';
}

export type ProbeEmailAccountResponse =
  | {ok: true; verifiedAt: string}
  | {ok: false; reason: 'CONNECTION_PROBE_FAILED'};

export interface EmailAccountListItem {
  id: string;
  from: string;
  fromName: string | null;
  replyTo: string | null;
  userId: string;
  domainId: string;
  dailyLimit: number | null;
  status: string;
  statusReason: string | null;
  smtpConfigured: boolean;
  imapConfigured: boolean;
  smtp: {authMethod: 'PASSWORD'; username: string} | null;
  imap: {authMethod: 'PASSWORD'; username: string} | null;
  smtpVerifiedAt: Date | null;
  imapVerifiedAt: Date | null;
  inboundEnabled: boolean;
  createdAt: Date;
  updatedAt: Date;
}
