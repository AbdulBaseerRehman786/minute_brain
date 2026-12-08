import { whatsappLink } from "@/config/site";
import { Icon } from "./Icon";

/** Floating WhatsApp click-to-chat button, shown on every page. */
export function WhatsAppButton({ message }: { message?: string }) {
  const href = whatsappLink(message ?? "Hi Estate BNK, I'd like some help with a property.");
  if (!href) {
    // Number not supplied yet: show the button so the layout is right, clearly marked.
    return (
      <span className="wa-float wa-float--missing" title="WhatsApp number not supplied yet" role="note">
        <Icon name="whatsapp" size={26} />
        <span className="visually-hidden">WhatsApp number not supplied yet</span>
      </span>
    );
  }
  return (
    <a className="wa-float" href={href} target="_blank" rel="noopener noreferrer" aria-label="Chat with us on WhatsApp">
      <Icon name="whatsapp" size={26} />
    </a>
  );
}
