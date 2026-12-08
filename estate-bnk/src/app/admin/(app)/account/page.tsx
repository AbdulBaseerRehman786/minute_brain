import { requireUser } from "@/lib/auth";
import { PasswordForm } from "./PasswordForm";

export const metadata = { title: "My account" };

export default async function AccountPage() {
  const me = await requireUser();
  return (
    <>
      <h1 className="a-h1">My account</h1>
      <p className="muted">Logged in as {me.name}.</p>
      <PasswordForm />
    </>
  );
}
