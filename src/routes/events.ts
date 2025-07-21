import Elysia, { t } from 'elysia';
export const streamRoute = new Elysia({
	name: 'routes:streamRoute',
	prefix: '/stream'
}).ws('/', {
	query: t.Object({
		roomId: t.String()
	}),
	message(ws) {
		const { roomId } = ws.data.query;
		ws.send({
			roomId,
			time: Date.now()
		});
	}
});
