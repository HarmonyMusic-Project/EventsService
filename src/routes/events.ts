import Elysia, { t } from 'elysia';

export const eventsRoute = new Elysia({
	name: 'routes:eventsRoute',
	prefix: '/events'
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
