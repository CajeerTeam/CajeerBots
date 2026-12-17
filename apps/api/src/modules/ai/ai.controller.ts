import { Body, Controller, Get, Post, Put, UseGuards } from '@nestjs/common';
import { permissions, type Principal } from '@cajeerbots/security';
import { CurrentPrincipal } from '../shared/auth-context.js';
import { RequireScopes } from '../shared/scopes.decorator.js';
import { ScopedAuthGuard } from '../shared/scoped-auth.guard.js';
import { parseBody } from '../shared/zod.js';
import { aiConfigSchema, aiGenerateSchema } from './ai.schemas.js';
import { AiService } from './ai.service.js';

@Controller('ai')
@UseGuards(ScopedAuthGuard)
export class AiController {
  constructor(private readonly ai: AiService) {}

  @Get('config')
  @RequireScopes(permissions.aiUse)
  configuration() { return this.ai.configuration(); }

  @Put('config')
  @RequireScopes(permissions.aiManage)
  update(@Body() body: unknown, @CurrentPrincipal() principal: Principal) {
    return this.ai.updateConfiguration(parseBody(aiConfigSchema, body).model, principal);
  }

  @Post('responses')
  @RequireScopes(permissions.aiUse)
  generate(@Body() body: unknown, @CurrentPrincipal() principal: Principal) {
    return this.ai.generate(parseBody(aiGenerateSchema, body), principal);
  }

  @Post('test')
  @RequireScopes(permissions.aiManage)
  test(@CurrentPrincipal() principal: Principal) { return this.ai.verifyConnection(principal); }

  @Get('usage')
  @RequireScopes(permissions.aiUse)
  usage(@CurrentPrincipal() principal: Principal) { return this.ai.usage(principal); }
}
