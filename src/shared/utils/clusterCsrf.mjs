let fetchOwner;

const mutationMethods = new Set(["POST", "PUT", "PATCH", "DELETE"]);

export function installClusterCsrfFetch(token, scope = globalThis) {
  if (!token || !scope.fetch || !scope.location?.origin) return () => {};
  if (!fetchOwner || scope.fetch !== fetchOwner.wrapper) {
    const nativeFetch = scope.fetch;
    const owner = { nativeFetch, wrapper: null, token, users: 0, scope };
    owner.wrapper = function clusterCsrfFetch(input, init) {
      const method = (init?.method ?? (input instanceof Request ? input.method : "GET")).toUpperCase();
      if (!mutationMethods.has(method)) return nativeFetch.call(scope, input, init);
      let target;
      try {
        const value = input instanceof Request ? input.url : input;
        target = new URL(value, scope.document?.baseURI || scope.location.href || scope.location.origin);
      } catch {
        return nativeFetch.call(scope, input, init);
      }
      if (target.origin !== scope.location.origin) return nativeFetch.call(scope, input, init);
      const request = new Request(input instanceof Request ? input : target.href, init);
      const headers = new Headers(request.headers);
      if (!headers.has("X-CSRF-Token")) headers.set("X-CSRF-Token", owner.token);
      return nativeFetch.call(scope, new Request(request, { headers }));
    };
    scope.fetch = owner.wrapper;
    fetchOwner = owner;
  }
  fetchOwner.token = token;
  fetchOwner.users++;
  let installed = true;
  return () => {
    if (!installed) return;
    installed = false;
    fetchOwner.users--;
    if (fetchOwner.users === 0) {
      if (scope.fetch === fetchOwner.wrapper) scope.fetch = fetchOwner.nativeFetch;
      fetchOwner = undefined;
    }
  };
}
