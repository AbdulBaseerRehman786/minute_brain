/** Tiny scripts that run in <head> before the first paint (kept in a plain module so the server can inline them). */
import { sceneScript } from "@/components/scene/mode";

/** Runs in <head> before paint: greet once per browser session, homepage only. */
export const greetScript = `try{if(location.pathname==="/"&&!sessionStorage.getItem("ebnk-greeted")){document.documentElement.classList.add("greet");sessionStorage.setItem("ebnk-greeted","1")}}catch(e){}`;

export const earlyScripts = greetScript + sceneScript;
