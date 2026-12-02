/**
 * Horvitz-Thompson weighted total/rate estimators + Empirical Bernstein confidence intervals.
 */

const APPROX_NOTE = "Request counts are inverse-probability estimates from sample_prob.";

export function canonicalSampleProb(value: number | null | undefined): number {
  return typeof value === "number" && Number.isFinite(value) && value > 0 && value <= 1
    ? value
    : 1;
}

function validateLengths(values: number[], probabilities: Array<number | null | undefined>): void {
  if (values.length !== probabilities.length) {
    throw new Error("values and probabilities must have the same length");
  }
}

export function samplingApproximation(
  probabilities: Array<number | null | undefined>,
): Record<string, unknown> {
  const minSampleProb = Math.min(1, ...probabilities.map(canonicalSampleProb));
  if (minSampleProb >= 1) return {};
  return {
    _approx: true,
    _approx_note: APPROX_NOTE,
    sampling: { weighted: true, min_sample_prob: minSampleProb },
  };
}

export function htTotal(values: number[], probabilities: Array<number | null | undefined>): number {
  validateLengths(values, probabilities);
  let sum = 0;
  for (let i = 0; i < values.length; i++) {
    sum += values[i] / canonicalSampleProb(probabilities[i]);
  }
  return sum;
}

export function empiricalBernsteinBound(values: number[], probabilities: Array<number | null | undefined>, delta: number = 0.05): number {
  validateLengths(values, probabilities);
  if (values.length === 0) return 0.0;

  let varHat = 0;
  let m = 0;

  for (let i = 0; i < values.length; i++) {
    const y = values[i];
    const p = canonicalSampleProb(probabilities[i]);
    const weighted = Math.abs(y) / p;
    varHat += ((1.0 - p) / (p * p)) * (y * y);
    if (weighted > m) {
      m = weighted;
    }
  }

  const logTerm = Math.log(3.0 / delta);
  return Math.sqrt(2 * varHat * logTerm) + (3 * m * logTerm);
}

export function htEstimatorWithCi(values: number[], probabilities: Array<number | null | undefined>, delta: number = 0.05): { estimate: number; lower: number; upper: number } {
  validateLengths(values, probabilities);
  if (values.length === 0) {
    return { estimate: 0.0, lower: 0.0, upper: 0.0 };
  }

  const estimate = htTotal(values, probabilities);
  const bound = empiricalBernsteinBound(values, probabilities, delta);

  return {
    estimate,
    lower: Math.max(0.0, estimate - bound),
    upper: estimate + bound,
  };
}
