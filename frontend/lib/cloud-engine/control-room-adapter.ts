import {
  cloudControlRoomCorrelate,
  cloudControlRoomRecentErrors,
  cloudRealtimeSeed,
  type ControlRoomPrivacyOptions,
} from "./control-room";

export interface ControlRoomAdapterDeps {
  decodeUriStrict: (raw: string) => string;
  controlRoomPrivacy: (request: Request) => ControlRoomPrivacyOptions;
}

export interface ControlRoomDispatchContext {
  request: Request;
  pathname: string;
  method: string;
}

export async function dispatchControlRoomRequest(
  ctx: ControlRoomDispatchContext,
  deps: ControlRoomAdapterDeps,
): Promise<Response | null> {
  const { request, pathname, method } = ctx;
  const controlRoomSeedMatch = pathname.match(/^\/api\/services\/([^/]+)\/realtime-seed$/);
  if (controlRoomSeedMatch && method === "GET") {
    return cloudRealtimeSeed(request, deps.decodeUriStrict(controlRoomSeedMatch[1]));
  }
  const controlRoomErrorsMatch = pathname.match(
    /^\/api\/services\/([^/]+)\/control-room\/recent-errors$/,
  );
  if (controlRoomErrorsMatch && method === "GET") {
    return cloudControlRoomRecentErrors(
      request,
      deps.decodeUriStrict(controlRoomErrorsMatch[1]),
      deps.controlRoomPrivacy(request),
    );
  }
  const controlRoomCorrelateMatch = pathname.match(
    /^\/api\/services\/([^/]+)\/control-room\/correlate$/,
  );
  if (controlRoomCorrelateMatch && method === "POST") {
    return cloudControlRoomCorrelate(
      request,
      deps.decodeUriStrict(controlRoomCorrelateMatch[1]),
      deps.controlRoomPrivacy(request),
    );
  }
  return null;
}
