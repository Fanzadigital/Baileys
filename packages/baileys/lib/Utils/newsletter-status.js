import { Boom } from '@hapi/boom';
import { proto } from '../../WAProto/index.js';
import { WAMessageStatus } from '../Types/Message.js';
import { getBinaryNodeChild, getBinaryNodeChildren, S_WHATSAPP_NET } from '../WABinary/index.js';
import { isJidNewsletter } from '../WABinary/jid-utils.js';
import { encodeNewsletterMessage, generateMessageIDV2 } from './generics.js';
import { generateWAMessage, normalizeMessageContent } from './messages.js';
const STATUS_ACK_TIMEOUT_MS = 20000;
const SERVER_ID_TIMEOUT_MS = 8000;
export const getNewsletterStatusMediaType = (message) => {
    const content = normalizeMessageContent(message);
    if (content?.imageMessage)
        return 'image';
    if (content?.videoMessage)
        return content.videoMessage.gifPlayback ? 'gif' : 'video';
    if (content?.audioMessage)
        return 'audio';
    return undefined;
};
const assertNewsletterJid = (jid) => {
    if (!isJidNewsletter(jid))
        throw new TypeError('Newsletter status target must be a @newsletter JID');
};
export const withNewsletterStatusAttribution = (content) => {
    const attributionType = proto.StatusAttribution?.Type?.NEWSLETTER_STATUS;
    return {
        ...content,
        contextInfo: {
            ...(attributionType !== undefined ? { statusAttributions: [{ type: attributionType }] } : {}),
            featureEligibilities: { canBeReshared: true },
            ...(content?.contextInfo || {})
        }
    };
};
const readIntAttr = (attrs, key) => {
    if (attrs?.[key] === undefined || attrs?.[key] === null || attrs?.[key] === '')
        return undefined;
    const parsed = Number.parseInt(String(attrs[key]), 10);
    return Number.isFinite(parsed) ? parsed : undefined;
};
export const parseNewsletterStatusAck = (node, { jid, messageId } = {}) => {
    if (!node || typeof node !== 'object')
        throw new TypeError('Newsletter status ack node is required');
    if (node.tag !== 'ack') {
        const error = new Error(`Newsletter status expected <ack>, got <${node.tag}>`);
        error.data = node;
        throw error;
    }
    const attrs = node.attrs || {};
    if (attrs.class !== undefined && attrs.class !== 'status') {
        const error = new Error(`Newsletter status ack has class "${attrs.class}", expected "status"`);
        error.data = node;
        throw error;
    }
    if (messageId && attrs.id && attrs.id !== messageId) {
        const error = new Error(`Newsletter status ack id mismatch: ${attrs.id} != ${messageId}`);
        error.data = node;
        throw error;
    }
    if (jid && attrs.from && attrs.from !== jid) {
        const error = new Error(`Newsletter status ack from mismatch: ${attrs.from} != ${jid}`);
        error.data = node;
        throw error;
    }
    return {
        class: attrs.class,
        from: attrs.from,
        id: attrs.id,
        t: readIntAttr(attrs, 't'),
        serverId: readIntAttr(attrs, 'server_id'),
        edit: attrs.edit,
        error: attrs.error !== undefined && attrs.error !== null && attrs.error !== '' ? String(attrs.error) : undefined,
        applicationError: readIntAttr(attrs, 'application_error'),
        backoff: readIntAttr(attrs, 'backoff'),
        node
    };
};
const waitForNewsletterStatusAck = (sock, jid, messageId, timeoutMs) => {
    const ws = sock.ws;
    return new Promise((resolve, reject) => {
        let settled = false;
        const finish = (fn) => {
            if (settled)
                return;
            settled = true;
            clearTimeout(timer);
            ws.off('CB:ack,class:status', onAck);
            ws.off('CB:ack', onAck);
            fn();
        };
        const onAck = (node) => {
            if (!node || node.tag !== 'ack')
                return;
            const attrs = node.attrs || {};
            if (attrs.id && attrs.id !== messageId)
                return;
            if (attrs.from && attrs.from !== jid)
                return;
            if (attrs.class && attrs.class !== 'status')
                return;
            finish(() => resolve(node));
        };
        const timer = setTimeout(() => {
            finish(() => reject(new Boom(`Newsletter status server ACK timed out for ${messageId}`, { statusCode: 408 })));
        }, timeoutMs);
        timer.unref?.();
        ws.on('CB:ack,class:status', onAck);
        ws.on('CB:ack', onAck);
    });
};
const waitForNewsletterStatusServerId = (sock, jid, messageId, timeoutMs) => {
    const ws = sock.ws;
    return new Promise(resolve => {
        let settled = false;
        const finish = (value) => {
            if (settled)
                return;
            settled = true;
            clearTimeout(timer);
            ws.off('CB:status', onStatus);
            resolve(value);
        };
        const onStatus = (node) => {
            if (node?.tag !== 'status')
                return;
            const attrs = node.attrs || {};
            if (attrs.from && attrs.from !== jid)
                return;
            if (attrs.id && attrs.id !== messageId)
                return;
            const serverId = readIntAttr(attrs, 'server_id');
            if (serverId !== undefined)
                finish(serverId);
        };
        const timer = setTimeout(() => finish(undefined), timeoutMs);
        timer.unref?.();
        ws.on('CB:status', onStatus);
    });
};
const buildNewsletterStatusNode = ({ jid, message, messageId, mediaType, mediaId }) => {
    assertNewsletterJid(jid);
    if (!messageId)
        throw new TypeError('Newsletter status messageId is required');
    if (mediaType && !mediaId) {
        throw new TypeError('Native newsletter status media requires the media handle returned by the newsletter upload');
    }
    const attrs = {
        to: jid,
        id: messageId,
        type: mediaType ? 'media' : 'text'
    };
    if (mediaType)
        attrs.media_id = String(mediaId);
    return {
        tag: 'status',
        attrs,
        content: [
            {
                tag: 'plaintext',
                attrs: mediaType ? { mediatype: mediaType } : {},
                content: encodeNewsletterMessage(message)
            }
        ]
    };
};
export const sendNewsletterStatus = async (sock, config, jid, content, options = {}) => {
    assertNewsletterJid(jid);
    if (!content || typeof content !== 'object' || Array.isArray(content)) {
        throw new TypeError('Newsletter status content must be an object');
    }
    const userJid = sock.authState?.creds?.me?.id;
    if (!userJid)
        throw new TypeError('Not authenticated');
    let uploadedMediaHandle;
    const upload = async (...args) => {
        const result = await sock.waUploadToServer(...args);
        if (args[1]?.newsletter) {
            uploadedMediaHandle = result?.handle ?? result?.media_id ?? result?.mediaId ?? result?.fbid ?? uploadedMediaHandle;
        }
        return result;
    };
    const messageContent = options.statusAttribution === false
        ? content
        : withNewsletterStatusAttribution(content);
    const fullMsg = await generateWAMessage(jid, messageContent, {
        logger: config.logger,
        userJid,
        upload,
        mediaCache: config.mediaCache,
        options: config.options,
        messageId: options.messageId || generateMessageIDV2(userJid)
    });
    const normalized = normalizeMessageContent(fullMsg.message);
    const mediaType = getNewsletterStatusMediaType(fullMsg.message);
    if (!mediaType && (normalized?.documentMessage || normalized?.stickerMessage)) {
        throw new TypeError('Native newsletter status supports text, image, video, gif, and audio');
    }
    const mediaHandle = options.mediaId ?? uploadedMediaHandle;
    const node = buildNewsletterStatusNode({
        jid,
        message: fullMsg.message,
        messageId: fullMsg.key.id,
        mediaType,
        mediaId: mediaHandle
    });
    const serverIdPromise = options.resolveServerId === false
        ? null
        : waitForNewsletterStatusServerId(sock, jid, fullMsg.key.id, options.serverIdTimeoutMs ?? SERVER_ID_TIMEOUT_MS);
    const ackPromise = waitForNewsletterStatusAck(sock, jid, fullMsg.key.id, options.ackTimeoutMs ?? STATUS_ACK_TIMEOUT_MS);
    await sock.sendNode(node);
    const ackNode = await ackPromise;
    const ack = parseNewsletterStatusAck(ackNode, { jid, messageId: fullMsg.key.id });
    if (ack.error) {
        throw new Boom(`Newsletter status rejected by server (${ack.error})`, {
            statusCode: Number(ack.error) || 502,
            data: ack
        });
    }
    const echoedServerId = serverIdPromise ? await serverIdPromise : undefined;
    fullMsg.status = WAMessageStatus.SERVER_ACK;
    fullMsg.newsletterStatusServerId = ack.serverId ?? echoedServerId;
    fullMsg.newsletterStatusAck = ack;
    return fullMsg;
};
export const sendNewsletterStatusReaction = async (sock, config, jid, parentServerId, reaction, options = {}) => {
    assertNewsletterJid(jid);
    const userJid = sock.authState?.creds?.me?.id;
    if (!userJid)
        throw new TypeError('Not authenticated');
    if (parentServerId === undefined || parentServerId === null || parentServerId === '') {
        throw new TypeError('Newsletter status reaction requires parentServerId');
    }
    const messageId = options.messageId || generateMessageIDV2(userJid);
    const isRevoke = reaction === undefined || reaction === null || reaction === '';
    const node = {
        tag: 'status',
        attrs: {
            to: jid,
            id: messageId,
            server_id: String(parentServerId),
            type: 'reaction',
            ...(isRevoke ? { edit: '7' } : {})
        },
        content: [{ tag: 'reaction', attrs: isRevoke ? {} : { code: reaction } }]
    };
    const ackPromise = waitForNewsletterStatusAck(sock, jid, messageId, options.ackTimeoutMs ?? STATUS_ACK_TIMEOUT_MS);
    await sock.sendNode(node);
    const ackNode = await ackPromise;
    const ack = parseNewsletterStatusAck(ackNode, { jid, messageId });
    if (ack.error) {
        throw new Boom(`Newsletter status reaction rejected by server (${ack.error})`, {
            statusCode: Number(ack.error) || 502,
            data: ack
        });
    }
    return { key: { remoteJid: jid, fromMe: true, id: messageId }, status: WAMessageStatus.SERVER_ACK, newsletterStatusAck: ack };
};
export const revokeNewsletterStatus = async (sock, jid, statusId, options = {}) => {
    assertNewsletterJid(jid);
    if (!statusId)
        throw new TypeError('Newsletter status revoke requires the status id');
    const node = {
        tag: 'status',
        attrs: { to: jid, id: statusId, type: 'text', edit: '8' },
        content: [{ tag: 'plaintext', attrs: {} }]
    };
    const ackPromise = waitForNewsletterStatusAck(sock, jid, statusId, options.ackTimeoutMs ?? STATUS_ACK_TIMEOUT_MS);
    await sock.sendNode(node);
    const ackNode = await ackPromise;
    const ack = parseNewsletterStatusAck(ackNode, { jid, messageId: statusId });
    if (ack.error) {
        throw new Boom(`Newsletter status revoke rejected by server (${ack.error})`, {
            statusCode: Number(ack.error) || 502,
            data: ack
        });
    }
    return { key: { remoteJid: jid, fromMe: true, id: statusId }, status: WAMessageStatus.SERVER_ACK, newsletterStatusAck: ack };
};
const decodeStatusPayload = (plaintext) => {
    const bytes = plaintext?.content;
    if (!bytes || Array.isArray(bytes))
        return undefined;
    try {
        return proto.Message.decode(bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes));
    }
    catch {
        return undefined;
    }
};
const parseStatusNode = (status) => {
    const plaintext = getBinaryNodeChild(status, 'plaintext');
    const reaction = getBinaryNodeChild(status, 'reaction');
    const meta = getBinaryNodeChild(status, 'meta');
    const reactions = getBinaryNodeChild(status, 'reactions');
    const viewsCount = getBinaryNodeChild(status, 'views_count');
    return {
        id: status.attrs?.id,
        serverId: readIntAttr(status.attrs, 'server_id'),
        t: readIntAttr(status.attrs, 't'),
        isSender: status.attrs?.is_sender === 'true',
        type: status.attrs?.type,
        edit: status.attrs?.edit,
        mediaType: plaintext?.attrs?.mediatype,
        interactionType: meta?.attrs?.interaction_type,
        reaction: reaction ? reaction.attrs?.code ?? '' : undefined,
        reactionCounts: reactions
            ? getBinaryNodeChildren(reactions, 'reaction').map(entry => ({
                code: entry.attrs?.code,
                count: readIntAttr(entry.attrs, 'count')
            }))
            : undefined,
        viewsCount: readIntAttr(viewsCount?.attrs, 'count'),
        message: decodeStatusPayload(plaintext),
        node: status
    };
};
export const getNewsletterStatuses = async (sock, jid, options = {}) => {
    assertNewsletterJid(jid);
    const attrs = { type: 'jid', jid, count: String(options.count ?? 20) };
    if (options.viewRole)
        attrs.view_role = String(options.viewRole).toLowerCase();
    if (options.before !== undefined && options.before !== null && options.before !== '')
        attrs.before = String(options.before);
    else if (options.after !== undefined && options.after !== null && options.after !== '')
        attrs.after = String(options.after);
    const result = await sock.query({
        tag: 'iq',
        attrs: { to: S_WHATSAPP_NET, xmlns: 'newsletter', type: 'get' },
        content: [{ tag: 'statuses', attrs }]
    });
    const statusesNode = getBinaryNodeChild(result, 'statuses');
    if (!statusesNode) {
        const error = new Error('Newsletter statuses response has no <statuses> child');
        error.data = result;
        throw error;
    }
    return {
        jid: statusesNode.attrs?.jid,
        t: readIntAttr(statusesNode.attrs, 't'),
        statuses: getBinaryNodeChildren(statusesNode, 'status').map(parseStatusNode)
    };
};
