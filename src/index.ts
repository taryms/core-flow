export interface PipelineContext<TMeta extends Record<string, unknown> = Record<string, unknown>> {
  readonly runId: string;
  readonly signal?: AbortSignal;
  readonly meta: Readonly<TMeta>;
}

export interface TaskStep<
  TInput = unknown,
  TOutput = unknown,
  TMeta extends Record<string, unknown> = Record<string, unknown>,
> {
  readonly name: string;
  readonly timeoutMs?: number;
  run(input: TInput, context: PipelineContext<TMeta>): Promise<TOutput> | TOutput;
}

export interface StepTrace {
  readonly name: string;
  readonly status: "ok" | "error" | "skipped";
  readonly durationMs: number;
  readonly error?: string;
}

export interface PipelineTrace {
  readonly runId: string;
  readonly totalDurationMs: number;
  readonly steps: readonly StepTrace[];
}

export interface PipelineHooks<TMeta extends Record<string, unknown> = Record<string, unknown>> {
  onStepStart?(stepName: string, context: PipelineContext<TMeta>): void;
  onStepFinish?(trace: StepTrace, context: PipelineContext<TMeta>): void;
}

export interface RunPipelineOptions<TMeta extends Record<string, unknown> = Record<string, unknown>> {
  readonly runId?: string;
  readonly signal?: AbortSignal;
  readonly meta?: TMeta;
  readonly hooks?: PipelineHooks<TMeta>;
}

export interface PipelineResult<TOutput> {
  readonly output: TOutput;
  readonly trace: PipelineTrace;
}

export class PipelineError extends Error {
  readonly code: "ABORTED" | "TIMEOUT" | "STEP_FAILED";
  readonly stepName: string;
  readonly durationMs: number;
  override readonly cause?: unknown;

  constructor(
    code: "ABORTED" | "TIMEOUT" | "STEP_FAILED",
    stepName: string,
    durationMs: number,
    message: string,
    cause?: unknown,
  ) {
    super(message);
    this.name = "PipelineError";
    this.code = code;
    this.stepName = stepName;
    this.durationMs = durationMs;
    this.cause = cause;
  }
}

function createRunId(): string {
  if (typeof globalThis.crypto?.randomUUID === "function") {
    return globalThis.crypto.randomUUID();
  }
  return `run_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
}

async function runWithTimeout<T>(
  promise: Promise<T>,
  timeoutMs: number | undefined,
  signal: AbortSignal | undefined,
  stepName: string,
  startedAt: number,
): Promise<T> {
  if (timeoutMs === undefined && signal === undefined) {
    return promise;
  }

  const controllers: Array<() => void> = [];
  let timerId: ReturnType<typeof setTimeout> | undefined;

  try {
    const guard = new Promise<never>((_, reject) => {
      if (signal?.aborted) {
        reject(
          new PipelineError(
            "ABORTED",
            stepName,
            performance.now() - startedAt,
            `Pipeline aborted before step "${stepName}".`,
            signal.reason,
          ),
        );
        return;
      }

      if (signal) {
        const onAbort = () => {
          reject(
            new PipelineError(
              "ABORTED",
              stepName,
              performance.now() - startedAt,
              `Pipeline aborted during step "${stepName}".`,
              signal.reason,
            ),
          );
        };
        signal.addEventListener("abort", onAbort, { once: true });
        controllers.push(() => signal.removeEventListener("abort", onAbort));
      }

      if (timeoutMs !== undefined) {
        timerId = setTimeout(() => {
          reject(
            new PipelineError(
              "TIMEOUT",
              stepName,
              performance.now() - startedAt,
              `Step "${stepName}" exceeded timeout of ${timeoutMs}ms.`,
            ),
          );
        }, timeoutMs);
      }
    });

    return await Promise.race([promise, guard]);
  } finally {
    if (timerId !== undefined) {
      clearTimeout(timerId);
    }
    for (const cleanup of controllers) {
      cleanup();
    }
  }
}

export async function runPipeline<
  TInput,
  TOutput = TInput,
  TMeta extends Record<string, unknown> = Record<string, unknown>,
>(
  input: TInput,
  steps: ReadonlyArray<TaskStep<any, any, TMeta>>,
  options: RunPipelineOptions<TMeta> = {},
): Promise<TOutput> {
  const { output } = await runPipelineWithTrace<TInput, TOutput, TMeta>(input, steps, options);
  return output;
}

export async function runPipelineWithTrace<
  TInput,
  TOutput = TInput,
  TMeta extends Record<string, unknown> = Record<string, unknown>,
>(
  input: TInput,
  steps: ReadonlyArray<TaskStep<any, any, TMeta>>,
  options: RunPipelineOptions<TMeta> = {},
): Promise<PipelineResult<TOutput>> {
  const runStart = performance.now();
  const context: PipelineContext<TMeta> = {
    runId: options.runId ?? createRunId(),
    signal: options.signal,
    meta: Object.freeze({ ...(options.meta ?? ({} as TMeta)) }) as Readonly<TMeta>,
  };

  const traces: StepTrace[] = [];
  let current: unknown = input;

  for (let i = 0; i < steps.length; i++) {
    const step = steps[i];
    const stepStart = performance.now();

    if (context.signal?.aborted) {
      const skippedTrace: StepTrace = {
        name: step.name,
        status: "skipped",
        durationMs: 0,
        error: "Aborted prior to execution",
      };
      traces.push(skippedTrace);
      options.hooks?.onStepFinish?.(skippedTrace, context);

      throw new PipelineError(
        "ABORTED",
        step.name,
        performance.now() - runStart,
        `Pipeline aborted before step "${step.name}".`,
        context.signal.reason,
      );
    }

    options.hooks?.onStepStart?.(step.name, context);

    try {
      const rawResult = step.run(current, context);
      const nextValue = await runWithTimeout(
        Promise.resolve(rawResult),
        step.timeoutMs,
        context.signal,
        step.name,
        stepStart,
      );

      const durationMs = performance.now() - stepStart;
      const okTrace: StepTrace = { name: step.name, status: "ok", durationMs };
      traces.push(okTrace);
      options.hooks?.onStepFinish?.(okTrace, context);
      current = nextValue;
    } catch (error) {
      const durationMs = performance.now() - stepStart;
      const pipelineError =
        error instanceof PipelineError
          ? error
          : new PipelineError(
              "STEP_FAILED",
              step.name,
              durationMs,
              `Step "${step.name}" failed: ${error instanceof Error ? error.message : String(error)}`,
              error,
            );

      const errTrace: StepTrace = {
        name: step.name,
        status: "error",
        durationMs,
        error: pipelineError.message,
      };
      traces.push(errTrace);
      options.hooks?.onStepFinish?.(errTrace, context);
      throw pipelineError;
    }
  }

  return {
    output: current as TOutput,
    trace: {
      runId: context.runId,
      totalDurationMs: performance.now() - runStart,
      steps: traces,
    },
  };
}
