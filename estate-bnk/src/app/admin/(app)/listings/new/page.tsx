import { requireUser } from "@/lib/auth";
import { supabaseServer } from "@/lib/supabase-server";
import { ListingEditor } from "../ListingEditor";

export const metadata = { title: "Add listing" };

export default async function NewListing() {
  const me = await requireUser();
  const db = await supabaseServer();
  const { data: brokers } = me.isAdmin
    ? await db.from("brokers").select("id, full_name").eq("active", true).order("full_name")
    : { data: null };
  return (
    <>
      <h1 className="a-h1">Add listing</h1>
      <ListingEditor isAdmin={me.isAdmin} brokers={brokers ?? undefined} myBrokerId={me.brokerId} />
    </>
  );
}
