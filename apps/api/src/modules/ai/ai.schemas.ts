import { z } from 'zod';

export const aiGenerateSchema = z.strictObject({
  input: z.string().trim().min(1).max(8000),
  model: z.string().regex(/^[A-Za-z0-9][A-Za-z0-9._-]{1,100}$/).optional(),
  maxOutputTokens: z.number().int().min(16).max(2048).default(512),
});
export const aiConfigSchema = z.strictObject({
  model: z.string().regex(/^[A-Za-z0-9][A-Za-z0-9._-]{1,100}$/),
});
