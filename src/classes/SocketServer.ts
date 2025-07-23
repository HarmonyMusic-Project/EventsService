import { Server, Socket } from 'socket.io';
import { ClientConnection } from './ClientConnection';

export class SocketServer {
	public readonly io: Server;
	public readonly roomData = new Map<
		string,
		{
			currentMedia: any;
			currentPlaylist: any;
			currentMediaControls?: {
				isPlaying: boolean;
				isLooping: boolean;
			};
			participants: {
				id: string;
				name?: string;
				avatarURL?: string;
			}[];
			hostId: string | null;
		}
	>();

	public constructor() {
		const port = parseInt(process.env['PORT'] ?? '4001');

		this.io = new Server(port, {
			path: '/events/',
			serveClient: false,
			cors: {
				origin: [
					process.env.NODE_ENV === 'development' ? 'http://localhost:3000' : 'https://harmony.tnfangel.com'
				],
				methods: ['GET', 'POST', 'PATCH', 'DELETE'],
				credentials: false
			},
			transports: ['polling', 'websocket'],
			pingInterval: 3000
		});

		console.log('Listening to port', port);
	}

	public async setup() {
		this.io.on('connection', this.createConnection.bind(this));
	}

	private async createConnection(socket: Socket) {
		const roomId = socket.handshake.auth?.['roomId'];

		if (!roomId || typeof roomId !== 'string') {
			socket.disconnect(true);
			return;
		}

		if (!this.roomData.has(roomId)) {
			this.roomData.set(roomId, {
				hostId: socket.id,
				currentMedia: null,
				currentPlaylist: {},
				currentMediaControls: {
					isLooping: false,
					isPlaying: false
				},
				participants: []
			});
		} else {
			const room = this.roomData.get(roomId);
			if (room && !room.hostId) room.hostId = socket.id;
		}

		await new ClientConnection(this, socket, roomId).create();
	}

	public getRoomData(roomId: string) {
		return this.roomData.get(roomId) || null;
	}
}
