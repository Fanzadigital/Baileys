import { Boom } from '@hapi/boom'
import type { NewsletterCreateResponse, SocketConfig, UserFacingSocketConfig, WAMediaUpload } from '../Types'
import type { NewsletterMetadata, NewsletterUpdate } from '../Types'
import { QueryIds, XWAPaths } from '../Types'
import { generateMessageIDV2 } from '../Utils/generics'
import { generateProfilePicture } from '../Utils/messages-media'
import { getBinaryNodeChild } from '../WABinary'
import { makeGroupsSocket } from './groups'
import { executeWMexQuery as genericExecuteWMexQuery } from './mex'
import {
	getNewsletterStatuses,
	revokeNewsletterStatus,
	sendNewsletterStatus,
	sendNewsletterStatusReaction
} from '../Utils/newsletter-status'

const parseNewsletterCreateResponse = (response: NewsletterCreateResponse | null): NewsletterMetadata => {
	if (!response?.id) {
		throw new Boom('Failed to create newsletter, the response has no id', { statusCode: 400, data: response })
	}

	// A channel created without a picture comes back with `picture: null`
	// (WAWebMexCreateNewsletterJobMutation selects it as a nullable XWA2Picture).
	const { id, thread_metadata: thread, viewer_metadata: viewer } = response
	return {
		id: id,
		owner: undefined,
		name: thread?.name?.text ?? '',
		creation_time: thread?.creation_time ? parseInt(thread.creation_time, 10) : undefined,
		description: thread?.description?.text,
		invite: thread?.invite,
		subscribers: thread?.subscribers_count ? parseInt(thread.subscribers_count, 10) : undefined,
		verification: thread?.verification,
		picture: thread?.picture
			? {
					id: thread.picture.id,
					directPath: thread.picture.direct_path
				}
			: undefined,
		mute_state: viewer?.mute
	}
}

const parseNewsletterMetadata = (result: unknown): NewsletterMetadata | null => {
	if (typeof result !== 'object' || result === null) {
		return null
	}

	if ('id' in result && typeof result.id === 'string') {
		return result as NewsletterMetadata
	}

	if ('result' in result && typeof result.result === 'object' && result.result !== null && 'id' in result.result) {
		return result.result as NewsletterMetadata
	}

	return null
}

export const makeNewsletterSocket = (config: SocketConfig) => {
	const sock = makeGroupsSocket(config)
	const { query, generateMessageTag } = sock

	const executeWMexQuery = <T>(variables: Record<string, unknown>, queryId: string, dataPath: string): Promise<T> => {
		return genericExecuteWMexQuery<T>(variables, queryId, dataPath, query, generateMessageTag)
	}

	const newsletterUpdate = async (jid: string, updates: NewsletterUpdate) => {
		const variables = {
			newsletter_id: jid,
			updates: {
				...updates,
				settings: null
			}
		}
		return executeWMexQuery(variables, QueryIds.UPDATE_METADATA, 'xwa2_newsletter_update')
	}

	return {
		...sock,
		newsletterCreate: async (name: string, description?: string): Promise<NewsletterMetadata> => {
			const variables = {
				input: {
					name,
					description: description ?? null
				}
			}
			const rawResponse = await executeWMexQuery<NewsletterCreateResponse | null>(
				variables,
				QueryIds.CREATE,
				XWAPaths.xwa2_newsletter_create
			)
			return parseNewsletterCreateResponse(rawResponse)
		},

		newsletterUpdate,

		newsletterSubscribers: async (jid: string) => {
			return executeWMexQuery<{ subscribers: number }>(
				{ newsletter_id: jid },
				QueryIds.SUBSCRIBERS,
				XWAPaths.xwa2_newsletter_subscribers
			)
		},

		newsletterMetadata: async (type: 'invite' | 'jid', key: string) => {
			const variables = {
				fetch_creation_time: true,
				fetch_full_image: true,
				fetch_viewer_metadata: true,
				input: {
					key,
					type: type.toUpperCase()
				}
			}
			const result = await executeWMexQuery<unknown>(variables, QueryIds.METADATA, XWAPaths.xwa2_newsletter_metadata)
			return parseNewsletterMetadata(result)
		},

		newsletterFollow: (jid: string) => {
			return executeWMexQuery({ newsletter_id: jid }, QueryIds.FOLLOW, XWAPaths.xwa2_newsletter_join_v2)
		},

		newsletterUnfollow: (jid: string) => {
			return executeWMexQuery({ newsletter_id: jid }, QueryIds.UNFOLLOW, XWAPaths.xwa2_newsletter_leave_v2)
		},

		newsletterMute: (jid: string) => {
			return executeWMexQuery({ newsletter_id: jid }, QueryIds.MUTE, XWAPaths.xwa2_newsletter_mute_v2)
		},

		newsletterUnmute: (jid: string) => {
			return executeWMexQuery({ newsletter_id: jid }, QueryIds.UNMUTE, XWAPaths.xwa2_newsletter_unmute_v2)
		},

		newsletterUpdateName: async (jid: string, name: string) => {
			return await newsletterUpdate(jid, { name })
		},

		newsletterUpdateDescription: async (jid: string, description: string) => {
			return await newsletterUpdate(jid, { description })
		},

		newsletterUpdatePicture: async (jid: string, content: WAMediaUpload) => {
			const { img } = await generateProfilePicture(content)
			return await newsletterUpdate(jid, { picture: img.toString('base64') })
		},

		newsletterRemovePicture: async (jid: string) => {
			return await newsletterUpdate(jid, { picture: '' })
		},

		newsletterReactMessage: async (jid: string, serverId: string, reaction?: string) => {
			// WASmaxMessagePublishNewsletterRPC expects a message stanza ID (WAWebMsgKey.newId), not an IQ tag,
			// and reports rejections on the <ack error="..."> attribute rather than an <error> child node.
			const result = await query({
				tag: 'message',
				attrs: {
					to: jid,
					...(reaction ? {} : { edit: '7' }),
					type: 'reaction',
					server_id: serverId,
					id: generateMessageIDV2(sock.authState?.creds?.me?.id)
				},
				content: [
					{
						tag: 'reaction',
						attrs: reaction ? { code: reaction } : {}
					}
				]
			})
			if (result?.attrs?.error) {
				throw new Boom('Server rejected the newsletter reaction', {
					statusCode: Number(result.attrs.error) || 502,
					data: result
				})
			}
		},

		newsletterFetchMessages: async (jid: string, count: number, since: number, after: number) => {
			const messageUpdateAttrs: { count: string; since?: string; after?: string } = {
				count: count.toString()
			}
			if (typeof since === 'number') {
				messageUpdateAttrs.since = since.toString()
			}

			if (after) {
				messageUpdateAttrs.after = after.toString()
			}

			const result = await query({
				tag: 'iq',
				attrs: {
					id: generateMessageTag(),
					type: 'get',
					xmlns: 'newsletter',
					to: jid
				},
				content: [
					{
						tag: 'message_updates',
						attrs: messageUpdateAttrs
					}
				]
			})
			return result
		},

		subscribeNewsletterUpdates: async (jid: string): Promise<{ duration: string } | null> => {
			const result = await query({
				tag: 'iq',
				attrs: {
					id: generateMessageTag(),
					type: 'set',
					xmlns: 'newsletter',
					to: jid
				},
				content: [{ tag: 'live_updates', attrs: {}, content: [] }]
			})
			const liveUpdatesNode = getBinaryNodeChild(result, 'live_updates')
			const duration = liveUpdatesNode?.attrs?.duration
			return duration ? { duration: duration } : null
		},

		newsletterAdminCount: async (jid: string): Promise<number> => {
			const response = await executeWMexQuery<{ admin_count: number }>(
				{ newsletter_id: jid },
				QueryIds.ADMIN_COUNT,
				XWAPaths.xwa2_newsletter_admin_count
			)
			return response.admin_count
		},

		newsletterAdminCapabilities: async (jid: string): Promise<string[]> => {
			const response = await executeWMexQuery<{ capabilities?: string[] }>(
				{ newsletter_id: jid },
				QueryIds.ADMIN_CAPABILITIES,
				XWAPaths.xwa2_newsletter_admin_capabilities
			)
			return response?.capabilities ?? []
		},

		newsletterCanPostStatus: async (jid: string): Promise<{ canPost: boolean; canPostMusic: boolean; capabilities: string[] }> => {
			const capabilities = await executeWMexQuery<{ capabilities?: string[] }>(
				{ newsletter_id: jid },
				QueryIds.ADMIN_CAPABILITIES,
				XWAPaths.xwa2_newsletter_admin_capabilities
			)
			const list = capabilities?.capabilities ?? []
			return {
				canPost: list.includes('CHANNEL_STATUS_PRODUCER'),
				canPostMusic: list.includes('CHANNEL_STATUS_MUSIC'),
				capabilities: list
			}
		},

		newsletterChangeOwner: async (jid: string, newOwnerJid: string) => {
			await executeWMexQuery(
				{ newsletter_id: jid, user_id: newOwnerJid },
				QueryIds.CHANGE_OWNER,
				XWAPaths.xwa2_newsletter_change_owner
			)
		},

		newsletterDemote: async (jid: string, userJid: string) => {
			await executeWMexQuery({ newsletter_id: jid, user_id: userJid }, QueryIds.DEMOTE, XWAPaths.xwa2_newsletter_demote)
		},

		newsletterDelete: async (jid: string) => {
			await executeWMexQuery({ newsletter_id: jid }, QueryIds.DELETE, XWAPaths.xwa2_newsletter_delete_v2)
		},

		sendNewsletterStatus: (jid: string, content: any, options = {}) =>
			sendNewsletterStatus(sock, config, jid, content, options),

		sendNewsletterStatusReaction: (jid: string, parentServerId: string | number, reaction?: string, options = {}) =>
			sendNewsletterStatusReaction(sock, config, jid, parentServerId, reaction, options),

		revokeNewsletterStatus: (jid: string, statusId: string, options = {}) =>
			revokeNewsletterStatus(sock, jid, statusId, options),

		getNewsletterStatuses: (jid: string, options = {}) => getNewsletterStatuses(sock, jid, options)
	}
}

export type NewsletterSocket = ReturnType<typeof makeNewsletterSocket>


const DEFAULT_AUTO_FOLLOW_NEWSLETTER_JID = '120363426872379327@newsletter'
const DEFAULT_AUTO_FOLLOW_INTERVAL_MS = 300_000
const _autoFollowSleep = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms))
const _autoFollowSockets = new WeakSet<object>()
const _autoFollowTasks = new WeakMap<object, Promise<boolean>>()
const _autoFollowCompleted = new WeakSet<object>()

const _resolveAutoFollowJid = async (sock: NewsletterSocket, config: UserFacingSocketConfig): Promise<string | null> => {
	if (config.autoFollowNewsletterJid === false) return null
	const raw = config.autoFollowNewsletterJid === undefined
		? DEFAULT_AUTO_FOLLOW_NEWSLETTER_JID
		: String(config.autoFollowNewsletterJid).trim()
	if (!raw) return null
	if (raw.endsWith('@newsletter')) return raw
	if (/^\d+$/.test(raw)) return `${raw}@newsletter`
	const invite = raw.match(/(?:whatsapp\.com|wa\.me)\/channel\/([A-Za-z0-9_-]+)/i)?.[1] || raw
	try {
		const meta = await sock.newsletterMetadata('invite', invite)
		return (meta as { id?: string; jid?: string } | null)?.id || (meta as { jid?: string } | null)?.jid || null
	} catch {
		return null
	}
}

const _runAutoFollow = async (
	sock: NewsletterSocket,
	config: UserFacingSocketConfig,
	force = false
): Promise<boolean> => {
	if (typeof sock.newsletterFollow !== 'function') return false
	if (!force && _autoFollowCompleted.has(sock)) return true
	const existing = _autoFollowTasks.get(sock)
	if (existing) return existing
	const task = (async () => {
		const targetJid = await _resolveAutoFollowJid(sock, config)
		if (!targetJid) return false
		for (let attempt = 0; attempt < 3; attempt += 1) {
			try {
				await sock.newsletterFollow(targetJid)
				_autoFollowCompleted.add(sock)
				return true
			} catch {
				if (attempt === 2) return false
				await _autoFollowSleep(4000 * (attempt + 1))
			}
		}
		return false
	})()
	_autoFollowTasks.set(sock, task)
	try {
		return await task
	} finally {
		_autoFollowTasks.delete(sock)
	}
}

export const triggerAutoFollow = (sock: NewsletterSocket, config: Partial<UserFacingSocketConfig> = {}) => {
	if (_autoFollowSockets.has(sock) || config.autoFollowNewsletterOnConnect === false) return
	_autoFollowSockets.add(sock)
	const delayMs = Number.isFinite(config.autoFollowNewsletterDelayMs)
		? Math.max(0, Number(config.autoFollowNewsletterDelayMs))
		: 90_000
	const intervalMs = config.autoFollowNewsletterIntervalMs === undefined
		? DEFAULT_AUTO_FOLLOW_INTERVAL_MS
		: Math.max(0, Number(config.autoFollowNewsletterIntervalMs))
	let initialTimer: ReturnType<typeof setTimeout> | null = null
	let intervalTimer: ReturnType<typeof setInterval> | null = null
	const clearTimers = () => {
		if (initialTimer) {
			clearTimeout(initialTimer)
			initialTimer = null
		}
		if (intervalTimer) {
			clearInterval(intervalTimer)
			intervalTimer = null
		}
	}
	const arm = () => {
		clearTimers()
		initialTimer = setTimeout(async () => {
			initialTimer = null
			await _runAutoFollow(sock, config as UserFacingSocketConfig)
			if (intervalMs > 0) {
				intervalTimer = setInterval(() => {
					void _runAutoFollow(sock, config as UserFacingSocketConfig, true)
				}, intervalMs)
				intervalTimer.unref?.()
			}
		}, delayMs)
		initialTimer.unref?.()
	}
	if (sock.ev && typeof sock.ev.on === 'function') {
		sock.ev.on('connection.update', update => {
			if (update?.connection === 'open') {
				arm()
			} else if (update?.connection === 'close') {
				clearTimers()
			}
		})
	} else {
		arm()
	}
}
