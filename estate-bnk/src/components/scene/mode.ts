/** Day/night and "lite" decisions for the homepage scene. */

export const NIGHT_FROM = 19; // 7 pm, visitor's own clock
export const DAY_FROM = 6; // 6 am

export function isNightHour(h: number) {
  return h >= NIGHT_FROM || h < DAY_FROM;
}

/**
 * Runs in <head> before the first paint, so the right scene shows straight away.
 * ?scene=night or ?scene=day overrides the clock (handy for previewing).
 * "scene-lite" = fewer effects for reduced-motion, data-saver or low-memory phones.
 */
export const sceneScript = `try{var d=document.documentElement,q=new URLSearchParams(location.search).get("scene"),h=new Date().getHours();if(q==="night"||(q!=="day"&&(h>=${NIGHT_FROM}||h<${DAY_FROM})))d.classList.add("scene-night");var c=navigator.connection,m=navigator.deviceMemory;if((c&&c.saveData)||(m&&m<=2)||matchMedia("(prefers-reduced-motion: reduce)").matches)d.classList.add("scene-lite")}catch(e){}`;
