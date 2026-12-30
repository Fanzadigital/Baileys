import type { SocketConfig, WAMessage } from '../Types/index.js';
type NewsletterStatusSocket = {
    authState: {
        creds: {
            me?: {
                id?: string;
            };
        };
    };
    ws: any;
    sendNode: (node: any) => Promise<void>;
    query: (node: any, timeoutMs?: number) => Promise<any>;
    waUploadToServer: (...args: any[]) => Promise<any>;
    mediaCache?: any;
    options?: any;
    logger?: any;
};
export declare const getNewsletterStatusMediaType: (message: any) => "image" | "video" | "gif" | "audio" | undefined;
export declare const withNewsletterStatusAttribution: (content: any) => any;
export declare const parseNewsletterStatusAck: (node: any, { jid, messageId }?: {
    jid?: string;
    messageId?: string;
}) => {
    class: any;
    from: any;
    id: any;
    t: number | undefined;
    serverId: number | undefined;
    edit: any;
    error: string | undefined;
    applicationError: number | undefined;
    backoff: number | undefined;
    node: any;
};
export declare const sendNewsletterStatus: (sock: NewsletterStatusSocket, config: Partial<SocketConfig>, jid: string, content: any, options?: {
    mediaId?: string;
    messageId?: string;
    ackTimeoutMs?: number;
    serverIdTimeoutMs?: number;
    statusAttribution?: boolean;
    resolveServerId?: boolean;
}) => Promise<WAMessage>;
export declare const sendNewsletterStatusReaction: (sock: NewsletterStatusSocket, config: Partial<SocketConfig>, jid: string, parentServerId: string | number, reaction?: string, options?: {
    messageId?: string;
    ackTimeoutMs?: number;
}) => Promise<{
    key: {
        remoteJid: string;
        fromMe: boolean;
        id: string;
    };
    status: any;
    newsletterStatusAck: any;
}>;
export declare const revokeNewsletterStatus: (sock: NewsletterStatusSocket, jid: string, statusId: string, options?: {
    ackTimeoutMs?: number;
}) => Promise<{
    key: {
        remoteJid: string;
        fromMe: boolean;
        id: string;
    };
    status: any;
    newsletterStatusAck: any;
}>;
export declare const getNewsletterStatuses: (sock: NewsletterStatusSocket, jid: string, options?: {
    count?: number;
    before?: string | number;
    after?: string | number;
    viewRole?: string;
}) => Promise<{
    jid: any;
    t: number | undefined;
    statuses: {
        id: any;
        serverId: number | undefined;
        t: number | undefined;
        isSender: boolean;
        type: any;
        edit: any;
        mediaType: any;
        interactionType: any;
        reaction: any;
        reactionCounts: {
            code: any;
            count: number | undefined;
        }[] | undefined;
        viewsCount: number | undefined;
        message: import("protococktail").proto.Message | undefined;
        node: any;
    }[];
}>;
export {};
