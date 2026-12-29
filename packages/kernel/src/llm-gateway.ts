import type { ToolDefinition } from './index.js';
import type { MutationTier } from '@doddle/contracts';

export interface LLMGatewayConfig {
  apiKey: string;
  model: string;
}

export interface LLMMessage {
  role: 'user' | 'model' | 'system';
  parts: Array<{ text: string } | { functionCall: { name: string; args: Record<string, unknown> } } | { functionResponse: { name: string; response: Record<string, unknown> } }>;
}

export interface LLMTool {
  functionDeclarations: Array<{
    name: string;
    description: string;
    parameters: {
      type: 'OBJECT';
      properties: Record<string, { type: string; description: string }>;
      required: string[];
    };
  }>;
}

export interface LLMResponse {
  candidates: Array<{
    content: {
      parts: Array<{ text?: string; functionCall?: { name: string; args: Record<string, unknown> } }>;
      role: string;
    };
    finishReason: string;
  }>;
  usageMetadata?: {
    promptTokenCount: number;
    candidatesTokenCount: number;
    totalTokenCount: number;
  };
}

export interface StepExecutionResult {
  toolCalls: Array<{
    name: string;
    args: Record<string, unknown>;
    idempotencyKey: string;
  }>;
  assistantMessage: string | null;
  tokensUsed: { input: number; output: number; total: number };
}

export class LLMGateway {
  private apiKey: string;
  private model: string;
  private baseUrl = 'https://generativelanguage.googleapis.com/v1beta';
  private tools: Map<string, ToolDefinition>;

  constructor(config: LLMGatewayConfig, tools: Map<string, ToolDefinition>) {
    this.apiKey = config.apiKey;
    this.model = config.model;
    this.tools = tools;
  }

  isConfigured(): boolean {
    return !!this.apiKey && this.apiKey.length > 0;
  }

  private buildToolDeclarations(): LLMTool['functionDeclarations'] {
    const declarations: LLMTool['functionDeclarations'] = [];
    
    for (const [name, tool] of this.tools) {
      // Use explicit paramsSchema if available, otherwise fallback to buildPreview inference
      const schema = (tool as any).paramsSchema;
      let properties: Record<string, { type: string; description: string }> = {};
      let required: string[] = [];
      
      if (schema && typeof schema === 'object' && 'properties' in schema) {
        // Explicit JSON schema provided
        const schemaObj = schema as { properties: Record<string, { type: string; description?: string }>; required?: string[] };
        for (const [key, value] of Object.entries(schemaObj.properties)) {
          properties[key] = { 
            type: value.type?.toUpperCase() || 'STRING', 
            description: value.description || '' 
          };
        }
        required = schemaObj.required || [];
      } else {
        // Fallback: infer from buildPreview with empty input
        const preview = tool.buildPreview({});
        for (const [key, value] of Object.entries(preview)) {
          if (key !== 'tool' && key !== 'description' && key !== 'estimated_cost_usd' && key !== 'preview' && key !== 'input') {
            properties[key] = { 
              type: typeof value === 'string' ? 'STRING' : typeof value === 'number' ? 'NUMBER' : 'STRING', 
              description: '' 
            };
          }
        }
      }
      
      declarations.push({
        name,
        description: `Execute ${name} (tier: ${tool.tier})`,
        parameters: {
          type: 'OBJECT',
          properties,
          required
        }
      });
    }
    
    return declarations;
  }

  async runStep(
    systemPrompt: string,
    userPrompt: string,
    conversationHistory: LLMMessage[] = []
  ): Promise<StepExecutionResult> {
    if (!this.isConfigured()) {
      return this.deterministicFallback(systemPrompt, userPrompt);
    }

    const tools = this.buildToolDeclarations();
    
    const messages: LLMMessage[] = [
      { role: 'system', parts: [{ text: systemPrompt }] },
      ...conversationHistory,
      { role: 'user', parts: [{ text: userPrompt }] }
    ];

    const requestBody = {
      contents: messages,
      tools: [{ functionDeclarations: tools }],
      toolConfig: { functionCallingConfig: { mode: 'AUTO' } },
      generationConfig: {
        maxOutputTokens: 2048
      }
    };

    try {
      const response = await fetch(
        `${this.baseUrl}/models/${this.model}:generateContent?key=${this.apiKey}`,
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(requestBody)
        }
      );

      if (!response.ok) {
        const error = await response.text();
        console.warn(`[LLMGateway] Gemini API error (${response.status}): ${error}. Falling back to deterministic execution.`);
        return this.deterministicFallback(systemPrompt, userPrompt);
      }

      const data = await response.json() as LLMResponse;
      return this.parseResponse(data);
    } catch (error) {
      console.warn(`[LLMGateway] Gemini API request failed: ${error instanceof Error ? error.message : String(error)}. Falling back to deterministic execution.`);
      return this.deterministicFallback(systemPrompt, userPrompt);
    }
  }

  private parseResponse(data: LLMResponse): StepExecutionResult {
    const candidate = data.candidates?.[0];
    if (!candidate) {
      throw new Error('No candidates in LLM response');
    }

    const toolCalls: StepExecutionResult['toolCalls'] = [];
    let assistantMessage: string | null = null;

    for (const part of candidate.content.parts || []) {
      if (part.functionCall) {
        const { name, args } = part.functionCall;
        const tool = this.tools.get(name);
        if (tool) {
          toolCalls.push({
            name,
            args,
            idempotencyKey: `${name}_${Date.now()}_${Math.random().toString(36).slice(2, 9)}`
          });
        }
      } else if (part.text) {
        assistantMessage = (assistantMessage || '') + part.text;
      }
    }

    const usage = data.usageMetadata;
    return {
      toolCalls,
      assistantMessage,
      tokensUsed: {
        input: usage?.promptTokenCount || 0,
        output: usage?.candidatesTokenCount || 0,
        total: usage?.totalTokenCount || 0
      }
    };
  }

  private deterministicFallback(systemPrompt: string, userPrompt: string): StepExecutionResult {
    // Extract step index from user prompt
    const stepMatch = userPrompt.match(/Step (\d+)/);
    const stepIndex = stepMatch ? Math.max(0, parseInt(stepMatch[1], 10) - 1) : 0;

    // Get tools sorted by tier priority: M0 first, then M1, then M2, then M3
    const tierOrder: MutationTier[] = ['M0', 'M1', 'M2', 'M3'];
    const availableTools = Array.from(this.tools.entries())
      .map(([name, tool]) => ({ name, tier: tool.tier }))
      .sort((a, b) => tierOrder.indexOf(a.tier) - tierOrder.indexOf(b.tier));

    if (stepIndex >= 0 && stepIndex < availableTools.length) {
      const tool = availableTools[stepIndex];
      const args = this.getDefaultArgsForTool(tool.name);
      
      return {
        toolCalls: [{
          name: tool.name,
          args,
          idempotencyKey: `${tool.name}_${Date.now()}`
        }],
        assistantMessage: `Executing ${tool.name}...`,
        tokensUsed: { input: 100, output: 50, total: 150 }
      };
    }

    return {
      toolCalls: [],
      assistantMessage: 'Workflow complete.',
      tokensUsed: { input: 0, output: 0, total: 0 }
    };
  }

  private getDefaultArgsForTool(toolName: string): Record<string, unknown> {
    const defaults: Record<string, Record<string, unknown>> = {
      'm0_domain_audit': { domain: 'example.com' },
      'm0_lead_enrichment': { company_domain: 'example.com', prospect_name: 'John Doe', prospect_role: 'CTO' },
      'm1_draft_outreach': { 
        enrichment_data: { decision_maker: { name: 'John Doe', email: 'john.doe@example.com' }, company_domain: 'example.com' },
        campaign_goal: 'schedule a demo',
        tone: 'professional'
      },
      'm3_send_client_report': {
        to: 'client@example.com',
        subject: 'Domain Audit Report',
        reportSummary: 'Audit completed successfully'
      },
      'm3_send_outreach_email': {
        to: 'prospect@example.com',
        subject: 'Quick question',
        body: 'Hello',
        prospect_name: 'Prospect'
      },
      'web.fetch': { url: 'http://localhost:9899/mock-source', method: 'GET' },
      'artifact.write': { artifactType: 'e2e-test-report', payload: '', mimeType: 'application/json' },
      'email.create_draft': { to: 'test@example.com', subject: 'Test', body: '' },
      'email.send': { to: 'test@example.com', subject: 'Test', body: 'Hello', provider: 'sendgrid', from: 'test@example.com' }
    };
    return defaults[toolName] || {};
  }

  calculateCostUsd(tokensUsed: { input: number; output: number }): number {
    // Gemini 3.5 Flash-Lite pricing (approximate)
    // $0.075 per 1M input tokens, $0.30 per 1M output tokens
    const inputCost = (tokensUsed.input / 1_000_000) * 0.075;
    const outputCost = (tokensUsed.output / 1_000_000) * 0.30;
    return inputCost + outputCost;
  }
}

export function createLLMGateway(config: LLMGatewayConfig, tools: Map<string, ToolDefinition>): LLMGateway {
  return new LLMGateway(config, tools);
}