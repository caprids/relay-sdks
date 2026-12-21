/**
 * Bundle this entry at build time: consumers do not inherit our pnpm patch. Until upstream retains
 * pending streams across close and errors unfinished receivers without a pull, use the pinned patch
 * in ts/patches for both source tests and the published adapter (#713).
 */
export { Session } from '@moq/qmux';
