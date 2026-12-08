import "./cluster.css";
import ClusterShell from "./client";

export default function Layout({ children }) {
  return <ClusterShell>{children}</ClusterShell>;
}
