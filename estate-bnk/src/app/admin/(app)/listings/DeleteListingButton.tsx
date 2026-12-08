"use client";

import { deleteListing } from "../../listing-actions";

export function DeleteListingButton({ id }: { id: string }) {
  return (
    <form
      action={deleteListing.bind(null, id)}
      onSubmit={(e) => {
        if (!confirm("Delete this listing and its photos for good?")) e.preventDefault();
      }}
    >
      <button className="btn btn--danger btn--sm">Delete this listing</button>
    </form>
  );
}
