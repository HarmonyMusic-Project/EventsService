import type { Socket } from 'socket.io';
import type { SocketServer } from './SocketServer';

export class ClientConnection {
	protected server: SocketServer;
	protected socket: Socket;
	protected roomId: string;

	constructor(server: SocketServer, socket: Socket, roomId: string) {
		this.server = server;
		this.socket = socket;
		this.roomId = roomId;
	}

	async create(): Promise<void> {
		this.socket.join(this.roomId);

		const roomData = this.server.getRoomData(this.roomId);

		if (roomData) {
			const name = this.socket.handshake.auth?.['name'];
			const avatarURL = this.socket.handshake.auth?.['avatarURL'];
			roomData.participants.push({ id: this.socket.id, name, avatarURL });
		}

		const participants = roomData?.participants
		// The position was reported a while ago; while playing, it has moved on since.
		const elapsed = roomData?.currentMediaControls?.isPlaying ? (Date.now() - (roomData.updatedAt ?? Date.now())) / 1000 : 0;
		this.socket.emit('ready', {
			...roomData,
			currentSeconds: (roomData?.currentSeconds ?? 0) + elapsed,
			id: this.socket.id,
			participants
		});

		this.socket.to(this.roomId).emit('syncParticipants', participants);

		this.handleEvents();
		this.handleDisconnections();
	}

	protected handleDisconnections() {
		this.socket.on('disconnect', async () => {
			const room = this.server.roomData.get(this.roomId);

			if (!room) return;

			const roomRef = this.server.io.sockets.adapter.rooms.get(this.roomId);
			const roomSize = roomRef?.size;

			if (!roomSize || roomSize === 0) {
				this.server.roomData.delete(this.roomId);
				return;
			}

			if (room.hostId === this.socket.id) {
				const socketIds = roomRef ? Array.from(roomRef) : [];
				const newHostId = socketIds.find((id) => id !== this.socket.id) || null;
				room.hostId = newHostId;
				if (newHostId) {
					this.socket.to(this.roomId).emit('newHost', { hostId: newHostId });
				}
			}

			room.participants = room.participants.filter((p) => p.id !== this.socket.id);
			this.server.io.to(this.roomId).emit('syncParticipants', room.participants)
		});
	}

	private handleEvents() {
		this.socket.on(
			'syncMedia',
			(data: {
				currentMedia: any;
				currentMediaControls?: {
					isPlaying: boolean;
					isLooping: boolean;
				};
				currentSeconds: number;
				requesterId?: string;
			}) => {
				const room = this.server.roomData.get(this.roomId);
				if (!room || room.hostId !== this.socket.id) return;
				room.currentMedia = data.currentMedia;
				room.currentMediaControls = data.currentMediaControls;
				room.currentSeconds = data.currentSeconds;
				room.updatedAt = Date.now();
				if (data.requesterId) {
					this.server.io.to(data.requesterId).emit('syncMedia', data);
				} else {
					this.socket.to(this.roomId).emit('syncMedia', data);
				}
			}
		);

		this.socket.on(
			'syncPlaylist',
			(data: {
				currentPlaylist: Record<string, any>;
			}) => {
				const room = this.server.roomData.get(this.roomId);
				if (!room || room.hostId !== this.socket.id) return;
				room.currentPlaylist = data.currentPlaylist;
				this.socket.to(this.roomId).emit('syncPlaylist', data);
			}
		);

		this.socket.on('addMediaToPlaylist', (media: any) => {
			const room = this.server.roomData.get(this.roomId);
			if (!room) return;
			room.currentPlaylist[media.id] = media;
			this.socket.to(this.roomId).emit('syncPlaylist', { currentPlaylist: room.currentPlaylist });
		});

		this.socket.on('seekTo', (currentSeconds: number) => {
			const room = this.server.roomData.get(this.roomId);
			if (!room || room.hostId !== this.socket.id) return;
			room.currentSeconds = currentSeconds;
			room.updatedAt = Date.now();
			this.socket.to(this.roomId).emit('seekTo', currentSeconds);
		});

		this.socket.on('requestSyncMedia', () => {
			const room = this.server.roomData.get(this.roomId);
			if (!room || !room.hostId) return;
			if (room.hostId === this.socket.id) return;
			this.server.io.to(room.hostId).emit('requestSyncMedia', { requesterId: this.socket.id });
		});

		this.socket.on('promoteHost', (newHostId: string) => {
			const room = this.server.roomData.get(this.roomId);
			if (!room || room.hostId !== this.socket.id) return;
			if (!room.participants.some((p) => p.id === newHostId)) return;
			room.hostId = newHostId;
			this.server.io.to(this.roomId).emit('newHost', { hostId: newHostId });
		});
	}
}
