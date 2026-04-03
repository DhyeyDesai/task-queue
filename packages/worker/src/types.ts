/** A handler function receives the job payload (all fields except `type`). */
export type HandlerFn = (payload: Record<string, string>) => Promise<void>;

/** Shape of a Redis Stream message as returned by xReadGroup. */
export interface StreamMessage {
  id: string;
  message: Record<string, string>;
}
