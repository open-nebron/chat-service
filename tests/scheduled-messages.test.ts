import Fastify from 'fastify';
import { afterEach, expect, it, vi } from 'vitest';
import { Redis } from 'ioredis';
import { registerSchedules, scheduleInput } from '../src/jobs/scheduled-messages.js';

afterEach(() => vi.useRealTimers());
it('rejects empty, past and distant schedules', () => {
  for (const [body,at] of [[' ',Date.now()+5000],['test',Date.now()-100],['test',Date.now()+31*86400000]]) {
    expect(scheduleInput.safeParse({body,at}).success).toBe(false);
  }
});

it.skipIf(!process.env.TEST_SCHEDULE_SOCKET)('delivers only once and supports cancellation on an isolated Redis instance', async () => {
  const redis = new Redis({path:process.env.TEST_SCHEDULE_SOCKET});
  const app = Fastify();
  const deliver = vi.fn().mockResolvedValue(undefined);
  const id = '11111111-1111-4111-8111-111111111111';
  const url = '/conversations/'+id+'/scheduled';
  Object.assign(app,{redis,config:{},authenticate:async (req:any)=>{req.user={userId:'me'};},
    repos:{conversations:{getById:async()=>({memberIds:['me'],kind:'direct'})}}});
  vi.useFakeTimers({toFake:['setInterval','clearInterval','Date']});
  registerSchedules(app,deliver);
  try {
    const payload = {body:'test',silent:true,at:Date.now()+2000};
    const cancel = await app.inject({method:'POST',url,payload});
    expect(cancel.statusCode).toBe(201);
    expect((await app.inject({method:'DELETE',url:url+'/'+cancel.json().id})).statusCode).toBe(204);
    await app.inject({method:'POST',url,payload});
    await vi.advanceTimersByTimeAsync(5000);
    await vi.waitFor(()=>expect(deliver).toHaveBeenCalledTimes(1));
    await vi.advanceTimersByTimeAsync(5000);
    expect((await app.inject({method:'GET',url})).json()).toHaveLength(0);
    expect(deliver.mock.calls[0][0]).toMatchObject({userId:'me',silent:true,conversationId:id});
  } finally {
    await app.close();
    await redis.quit();
  }
});
