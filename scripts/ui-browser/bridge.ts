// Web mode lets the page pick its bridge: the HTTP bridge to a real daemon (default) or the mock
// (`?bridge=mock`). The browser simulation (journeys) is built without this switch and uses the mock only.
import * as http from './http-bridge';
import * as mock from './tauri-mock';

const useMock = new URLSearchParams(location.search).get('bridge') === 'mock';
const impl = useMock ? mock : http;

export const invoke = impl.invoke;
export const listen = impl.listen;
export const convertFileSrc = impl.convertFileSrc;
export const isTauri = impl.isTauri;
