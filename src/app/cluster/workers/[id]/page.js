import Worker from "./worker";

export function generateStaticParams() {
  return Array.from({ length: 14 }, (_, index) => ({ id: `PC${String(index + 1).padStart(2, "0")}` }));
}

export default async function Page({ params }) {
  const { id } = await params;
  return <Worker id={id} />;
}
