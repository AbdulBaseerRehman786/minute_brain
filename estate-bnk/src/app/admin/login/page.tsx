import { LogoMark, Wordmark } from "@/components/Logo";
import { LoginForm } from "./LoginForm";

export const metadata = { title: "Log in" };

export default function LoginPage() {
  return (
    <main id="main" className="a-login">
      <div className="a-login__brand">
        <LogoMark size={56} animate />
        <Wordmark />
        <p className="eyebrow">Team dashboard</p>
      </div>
      <LoginForm />
    </main>
  );
}
