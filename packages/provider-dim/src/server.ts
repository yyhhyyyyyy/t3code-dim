export { DimDriver, type DimDriverEnv } from "./server/driver.ts";
export {
  DIM_PROVIDER,
  makeDimAdapter,
  type DimAdapterOptions,
  type DimConnectionFactory,
  type DimConnectionFactoryError,
} from "./server/adapter.ts";
export { connectDim, type DimConnection } from "./server/transport.ts";
export { dimDaemonEndpoint } from "./server/daemon.ts";
export { makeDimSessionManagement } from "./server/sessionManagement.ts";
export { DimSettings } from "./settings.ts";
