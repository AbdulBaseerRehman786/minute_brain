import Link from "next/link";

export default function NotFound() {
  return (
    <main id="main" className="section">
      <div className="container center">
        <h1 className="page-title">Page not found</h1>
        <p className="muted">The page you're looking for doesn't exist.</p>
        <Link href="/" className="btn btn--primary">Back to home</Link>
      </div>
    </main>
  );
}
