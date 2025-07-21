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
		console.log('client', this.socket.id, 'connected');
		this.socket.join(this.roomId);
		this.emitReady();
		this.handleDisconnections();
	}

	protected handleDisconnections() {
		this.socket.on('disconnect', () => {
			console.log('client', this.socket.id, 'disconnected');
		});
	}

	private emitReady() {
		this.socket.emit('ready', {});
	}
}
