import { Server, Socket } from 'socket.io';
import { ClientConnection } from './ClientConnection';

export class SocketServer {
    private readonly io: Server;

    public constructor() {
        const port = parseInt(process.env['PORT'] ?? '4001');

        this.io = new Server(port, {
            path: '/.proxy/events/',
            serveClient: false,
            cors: {
                origin: [
                    process.env.NODE_ENV === 'development'
                        ? 'http://localhost:4000'
                        : 'https://harmony-events.tnfangel.com'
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
        this.io.on('connection', this.createConnection);
    }

    private async createConnection(socket: Socket) {
        const roomId = socket.handshake.auth?.['roomId'];

        if (!roomId || typeof roomId !== 'string') {
            socket.disconnect(true);
            return;
        }

        await new ClientConnection(this, socket, roomId).create();
    }
}
